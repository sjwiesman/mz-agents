# Which workloads does reacting to data simplify, and by how much?

mz-workflows re-runs a workflow body when data it read changes. The paper claims this as the system's distinguishing property. This document tests the claim on program simplicity and on correctness under races. It does not measure latency, throughput, storage or footprint.

The short answer is at the end, under "Summary".

## How to read this

- **Run** means a test executed and asserted the outcome. **Reasoned** means the outcome was derived from the code and the linked documentation, and nothing executed.
- Every framework may use its best documented route from another team's table to a workflow. The infrastructure that route needs is listed for every framework, mz-workflows included.
- Lines of code are counted one way for every file: no imports, blank lines, comments or docstrings. SQL in a string constant counts. The counts therefore differ from the older table in `COMPARISON.md`.
- "Concepts" are the framework mechanisms a correct implementation uses. They are listed by name, so a reader can disagree with the count.
- Line counts are not summed across scenarios. They show the code each program here needs, in one author's idiom per framework. They do not show difficulty or what a program leaves out, and the programs of one scenario do not always implement one contract (section 3 states where).
- A competitor fact marked "unverified" was read from documentation and not checked by a run or against the installed package in this repository.
- No implementation uses its framework's flow control. Inngest functions take `debounce=`, `throttle=`, `rate_limit=` and `concurrency=` (`create_function` in `inngest` 0.5.20). DBOS has `Debouncer`, and queues with `concurrency`, `worker_concurrency` and a rate `limiter` (`dbos` 3.4.0 and later). Both were read from the installed package signatures and not run. Where a result turns on flapping (I6, W6, F3, F6, E4), it depends on this choice.

| Framework | Version | Reactive scenarios | Status |
|---|---|---|---|
| mz-workflows | this repository | S2, S3, S9, S10, S11 | Run: `tests/examples/test_reactivity*.py` and `test_comparisons.py`, on the engine and runtime against a local Materialize. Source rows are written with `INSERT` and `UPDATE` into Materialize tables. No Postgres source was created, so the change-data-capture hop itself is not run. |
| Temporal | `temporalio` 1.36.1 | S2c, S3c, S9, S10, S11 | Run: `races/test_temporal.py`, on the time-skipping test server. The test calls the consumer's function where Kafka would. Debezium and Kafka are not run. |
| DBOS | `dbos` 3.5.0 (S11: 3.7.0) | S2c, S3c, S9, S10, S11 | Run: `races/test_dbos.py`, on Postgres 16 (S11 on Postgres 18) with the real triggers, `dbos.send_message` and `dbos.enqueue_workflow`. |
| Restate | `restate-sdk` 1.5.1 (S11: 1.5.5) | S2c, S3c, S11 | Not run. Reasoned. Import-checked, and the service set builds. S11's API was checked against the current Python SDK docs and `context.py`. No server or Kafka was run. |
| Inngest | `inngest` 0.5.20 | S2c, S3c | Not run. Reasoned. Import-checked. No dev server was run, and the shape of the Neon event payload is assumed. |

Service calls are stubs or recorders in every run. A crash of a worker or of the runtime is not part of any interleaving here.

## 1. Taxonomy: how a workload depends on changing data

| Class | Example | What a reactive engine removes | What a non-reactive engine hand-writes | Scenario |
|---|---|---|---|---|
| A. A decision revised mid-flight | A refund that must stop, or be reversed, when a chargeback opens | The change feed's routing, the handler, the re-check before acting, the cancellation of pending requests, the compensation branch and the watch after the effect | All six. See section 3 | S2, S2c |
| B. A wait on a data condition | Mail a survey when a shipment is delivered | The registration of the wait and the race between registering and the change | A feed route, a wake-up, and a read before or after the wait to close the registration race | S3, S3c |
| C. Shared work, deduplicated across cases | One fraud review per customer, one refund per order | Nothing reactive. This is identity, not reaction | Keyed state (Restate, DBOS) or a get-or-create activity (Temporal) | S4 |
| D. Fan-out whose membership changes | Hold every order while it is on a recall list | The start of a case per member, the stop when a member leaves, and the undo of what the member did | A feed route that starts and signals one workflow per member, and a reconcile loop in it | S9 |
| E. A long-lived entitlement that tracks a policy | A perk granted while a customer is gold | The feed route and the reconcile loop | An entity workflow that reconciles "granted" with "entitled" | S10 |
| F. A schedule that data cancels | Dunning: reminders and a suspension until an invoice is paid | The feed routes, the race of each deadline against the cancelling change, the compensation when it comes, and the recomputation of deadlines when their inputs change | Two feed routes, a deadline race per step, a hand-written reinstatement, and deadlines frozen at the start | S11 |
| G. An agent loop with fast tool turns | A chat assistant | Nothing. Reads of other teams' data are incidental | Nothing extra | S5 |
| H. A pipeline with no external reads | Pagination, a saga | Nothing | Nothing extra | S6, S7 |
| I. A decision that must not be revised | A quote honoured at the price first read | Nothing. Reaction is the hazard here | Nothing. A recorded step result is the default | discussed in section 6 |

What each competitor documents for classes A, B, D and E:

| Framework | Route from another team's row to a workflow | Source |
|---|---|---|
| Temporal | None built in. A consumer sends Signals. Signal-With-Start reaches a workflow whether or not it runs. "The typically approach is to have a Kafka consumer that dispatches signals to workflows" is a forum answer, not documentation. No official sample was found (unverified). | https://docs.temporal.io/sending-messages , https://community.temporal.io/t/listening-to-event-streams-in-a-workflow/10677/2 |
| Restate | A Kafka subscription invokes a handler per record. For a Virtual Object the record key is the object key, and events arrive "in the order in which they arrived on the topic partition". The page states no exactly-once guarantee. A handler can also be called over HTTP ingress by any system that can send a request. Unverified: nothing here was run against a Restate server. | https://docs.restate.dev/services/invocation/kafka |
| DBOS | `dbos.send_message` and `dbos.enqueue_workflow` are PL/pgSQL functions "that you can call from stored procedures or triggers", only "from code running in the same database". Python also has `@DBOS.kafka_consumer`. No Python change-data-capture receiver is documented. | https://docs.dbos.dev/explanations/system-tables , https://docs.dbos.dev/python/tutorials/kafka-integration |
| Inngest | Unverified, read from the documentation: the Neon integration turns row changes into events (`db/<table>.<operation>` in the Neon guide). It needs logical replication, supports one database connection per account, and only the production environment. Whether Inngest offers the same for Postgres hosts other than Neon was not checked. `cancel=` cancels a run on a matching event, between steps. `wait_for_event` waits for one. | https://www.inngest.com/docs/features/events-triggers/neon , https://neon.com/docs/guides/logical-replication-inngest , https://www.inngest.com/docs/features/inngest-functions/cancellation/cancel-on-events , https://www.inngest.com/docs/reference/python/steps/wait-for-event |
| mz-workflows | A Materialize Postgres source. "Before creating a PostgreSQL source, you must set up logical replication in the upstream database", with a publication. | https://materialize.com/docs/sql/create-source/postgres/ |

## 2. Infrastructure, counted the same way

What must exist before the first reactive workflow runs, beyond the framework's own server and workers.

| | On the other team's database | Between the database and the workflows | Code the user owns for routing |
|---|---|---|---|
| mz-workflows | Logical replication, a publication, a replication user | A Materialize cluster with a Postgres source per database | None. A `view(...)` declaration per relation |
| Temporal | Logical replication, a replication user | Debezium on Kafka Connect, a Kafka topic per table, a consumer process | `temporal/cdc_bridge.py`: 75 lines, written once and shared by S2c, S3c and S10. S9 adds 9 |
| Restate | Logical replication, a replication user | Debezium on Kafka Connect, a Kafka topic per table, one subscription per topic | A feed object per table: 14 to 17 lines each |
| DBOS | A trigger per table, and the DBOS system tables in the same database | Nothing | The trigger: 11 to 18 lines of SQL per table |
| Inngest (unverified) | Logical replication, on a Neon database for the route used here | Nothing the user runs | None for delivery. An application table to correlate runs (S2c) |

Three points a reviewer should hold on to:

1. mz-workflows is not free of infrastructure. It asks the other team for the same grant Debezium does, and it runs a cluster where the others run a connector and a topic.
2. The DBOS trigger runs inside the other team's write transaction. `dbos.send_message` raises when its destination does not exist (read from the function's source in `dbos` 3.5.0, `_migration.py`). An error in the trigger aborts the payments team's write. The triggers here select only existing workflows.
3. Inngest's route, as its documentation describes it (unverified), has the least to run and the narrowest reach: one hosting provider, one connection, production only.

## 3. Class A: a decision revised mid-flight (S2, S2c)

### Size

| | Lines | Mechanisms the author uses |
|---|---|---|
| mz-workflows | 19, plus 10 in `s1_refund.py` for the reversal action and `undo=` | 7: a view read is a premise. `ctx.maintain` with `commit_after=` for the refund, `ctx.commit` for the mails. A plain return keeps the case live, `ctx.end` ends it. Returning withdraws what the run omits, waiting holds it. A step is fixed once it returns. `undo=`. The settle window |
| Temporal | 117, plus the 75-line bridge | 8: a signal handler. `wait_condition` over approval and flag. The `RowWatch` workflow with Signal-With-Start. A subscribe activity that holds a client. A re-read of the flag in the refund activity. A watch window after the refund with a reversal branch. A search attribute and an update validator to withdraw the request. Continue-as-new for the watch |
| DBOS | 120: the 89-line workflow of S2, and 31 for the trigger and wiring | 7: the trigger. A workflow ID that carries the order, for routing. One mailbox topic for approvals and changes. A recorded clock to rebuild the deadline. The re-read before the refund. A watch loop after the refund with its own re-read. Attributes that hide the request |
| Restate (not run) | 168 | 8: the subscription. A feed object. A watch object per ticket. Numbered promises, because a promise resolves once and the flag flips more than once. `select` over promise and timer. The re-read. A reversal owned by the watch. Subscribe and unsubscribe |
| Inngest (not run) | 98, in four functions | 8: the Neon events. A `cancel=` expression. A cleanup function on `inngest/function.cancelled`. A restart function. An application table for correlation. The re-read before and after the refund. An idempotency key per attempt. `wait_for_event` |

The programs do not implement one contract. Temporal's S2c holds a case for at most 7 days while a chargeback is open and reverses a refund for 60 days after it (`temporal/s2c_chargeback_signal.py`, `CHARGEBACK_HOLD` and `REVERSAL_WINDOW`). mz-workflows keeps the refund reversible for 120 days, then commits it, and holds the case while the chargeback is open with no limit (`mz_workflows/s2_chargeback.py`, `WINDOW`). DBOS and Restate watch for 120 days after the refund, and Inngest's reversal function has no time limit. The line counts compare these programs, not one specification.

For reference, the polling versions of S2 are 145 (Temporal), 127 (DBOS) and 155 (Restate). A change feed shortens Temporal's by 28 lines and lengthens Restate's by 13. The bulk of S2 in every other framework is not the feed. It is the six things the reactive body does not write: the handler, the re-check, the withdrawal of the approval, the compensation branch, the watch after the refund, and the bookkeeping to resume after the flag clears.

### Interleavings

`open` is `payment_state.open_chargeback`. "Right" is the outcome S2 asks for.

| | mz-workflows | Temporal | DBOS | Restate (not run) | Inngest (not run) |
|---|---|---|---|---|---|
| I1. Opens before the decision | Right. The model is not asked. **Run** | Right. **Run** | Right. **Run** | Right. Reasoned | Right, by a read in the first step. Reasoned |
| I2. Opens while a person is asked, then clears | Right. The request leaves the queue and returns with the same identity. The model is not asked again. An answer given in between is kept. **Run** | Right. **Run** | Right. **Run** | Right. Reasoned | Restarts. The cancelled run is gone, so the model and the reviewer are asked again and the four hours restart. Reasoned |
| I3. Opens after the decision, before the refund is sent | Right. A change that commits inside the refund's settle window withdraws it and the provider is never called. One that commits after the window is I4. **Run** | Right, by the hand-written re-read, with the change event delayed. **Run** | Right, by the hand-written re-read. **Run** | Right, by the re-read. Reasoned | Right, by the re-read. Reasoned |
| I4. Opens during the provider call | Refunded, then reversed once. **Run** | Refunded, then reversed once. **Run** | Refunded, then reversed once. **Run** | Refunded, then reversed. Reasoned | Refunded, then reversed inside the same step by a second re-read. Reasoned |
| I5. Opens after the refund | Reversed once. **Run** | Reversed once. **Run** | Reversed once. **Run** | Reversed. Reasoned | Reversed by the third function. Reasoned |
| I6. Opens after the refund and clears at once. Depends on configuration | Not reversed. A flap shorter than the reversal's 30 second settle window sends nothing. **Run** | Reversed, in every run, as written: the workflow acts on the first signal. **Run** | Not reversed, by a hand-written re-read before the reversal. **Run** | Reversed, as written. Reasoned | Reversed, as written. Reasoned |
| I7. Several changes with no time between | After the refund, open, clear, open: reversed once. During the approval, open, clear: one request, one refund, one mail. **Run** | Not run | Not run | Not run | Not run |
| I8. The payments transaction writes the flag before the workflow starts and commits after the refund | Cannot occur as a miss: the body reads committed data, and the commit is a change that re-runs it. Reasoned, with I5 as the run evidence | Right, late by the pipeline's lag. The event follows the commit. Reasoned | **Missed.** The trigger found no workflow, the workflow read the old value twice, and the refund stands with a chargeback open. **Run** | Right, late by the pipeline's lag. Reasoned | Not analysed |

Findings:

- With a careful author, every framework reaches the right outcome in I1 to I5. The difference is who supplies the correctness. In mz-workflows the engine does. In the others it is the re-read before the refund, written by hand in all four, and the watch after the refund.
- **I8 is the one stale effect found by running S2c.** It is a property of the trigger route, not of DBOS workflows: a trigger sees workflows that exist when it fires, and a workflow sees rows committed when it reads. A transaction that spans both is seen by neither. It needs a payments transaction that stays open across the model call. Another read does not close it: a transaction that commits after the workflow's last read is missed however many reads come before. What closes it is a route that delivers the change after it commits, to the workflows that exist then: a change feed, as the Temporal and Restate versions use, or an outbox table the trigger writes inside the payments transaction and a consumer drains after commit. Neither is in the DBOS S2c here, and nothing in the framework prompts the author to add one.
- **I6 splits the programs as configured, and the scenario does not say who is right.** S2 says a chargeback that opens after the refund reverses it. Read literally, the Temporal, Restate and Inngest programs comply and the mz-workflows program does not. mz-workflows acts on the value that survives the settle window its reversal action declares. The split is a configuration, not a capability: a debounce before the reversal is a few lines in each competitor (a timer and a re-read in Temporal or Restate, `Debouncer` in DBOS, `debounce=` in Inngest), and gives the mz-workflows outcome. A design that must act on every transition should not rely on a settle window.
- **Inngest's `cancel=` does not meet "carry on as in S1".** Cancellation "takes effect between steps" and "does not undo a call that already completed" (https://www.inngest.com/docs/features/inngest-functions/cancellation). A cancelled run cannot resume. This is reasoned from the documentation and the code, not run.
- Temporal's and Restate's feed objects replay the row's last known value to a new subscriber. When the pipeline lags, that value can be older than the one the workflow just read, and the workflow briefly holds a case for a chargeback that has cleared. It recovers when the newer event arrives. Reasoned.

### What mz-workflows gets wrong or makes the author learn

- **Mail cannot be withdrawn after it is sent.** In I2 the customer receives "a chargeback is in progress" and later "we refunded" (stated in `mz_workflows/NOTES.md`, not asserted by a test). After a refund, a chargeback and a clear, the customer has the "refunded" and the "chargeback" mail and nothing for the second refund, because a committed mail is sent once per case (asserted by `test_s2_chargeback_after_the_refund_reverses_it`). Only a flap shorter than the mail's 10 second window sends nothing. The other frameworks send the first mail once, by a flag in the code.
- **Returning withdraws and waiting holds.** A body that parks after it changes its mind keeps the refund. Nothing checks this rule.

## 4. Class B: a wait on a data condition (S3, S3c)

### Size

| | Lines | Mechanisms |
|---|---|---|
| mz-workflows | 34, of which the body is 11 | 1: `rows.until` |
| Temporal | 25, plus the bridge | 3: the signal, `wait_condition` with a timeout, the subscription |
| DBOS | 36, of which the trigger is 11 | 4: the trigger, a registration attribute, `recv` with a timeout, a read after registering and another at the deadline |
| Restate (not run) | 31 | 4: the subscription, the feed object, an awakeable, `select` |
| Inngest (not run) | 22 | 2: `wait_for_event`, a read before and after it |

With a change feed, S3 is a tie on lines. Polling versions are 47 (Temporal), 37 (DBOS) and 36 (Restate).

### Interleavings

| | mz-workflows | Temporal | DBOS | Restate (not run) | Inngest (not run) |
|---|---|---|---|---|---|
| W1. Delivered before the wait starts | Right. **Run** | Right. The watch replays the last value. **Run** | Right, by the read after registering. **Run** | Right. The feed object serializes both. Reasoned | Right, by the read before the wait. Reasoned |
| W2. Delivered during the wait | Right. **Run** | Right. **Run** | Right. **Run** | Right. Reasoned | Right. Reasoned |
| W3. The delivery lands between "check" and "wait is registered" | Cannot occur. The read and the wait are one read at one timestamp. Reasoned | Cannot occur. The watch workflow orders subscribers and changes. Reasoned | **Seen only at the deadline.** Survey sent seven days late. Without the second read, an apology for a delivered parcel. **Run** | Cannot occur. Reasoned | **Seen only at the deadline.** The documentation states the cause: "A matching event sent earlier will not resume this wait." Reasoned |
| W4. Never delivered | Apology at the deadline. **Run** | Apology. **Run**, with time skipped | Apology. Reasoned | Apology. Reasoned | Apology. Reasoned |
| W5. Delivered, then corrected before the mail goes out | Either, as S3 is written. The body returns `ctx.end` on `delivered`. A correction after the engine seals the case, a fraction of a second later, is not seen and the survey is sent. A correction before the seal withdraws the survey and the wait resumes. Both observed. **Run**. A body that returns without `ctx.end` stays live, so the correction always re-runs it and a survey still inside its settle window is withdrawn. Reasoned | Stale. Reasoned | Stale. Reasoned | Stale. Reasoned | Stale. Reasoned |
| W6. Delivered, then `lost`, with no time between | No survey. The wait reads values and sees `lost`. **Run** | Survey sent, in every run. **Run** | Survey. The trigger fires on `delivered`. Reasoned | Survey. Reasoned | Survey. Reasoned |

Findings:

- The registration race (W3) is the classic bug of event-driven waits, and it is where a read-as-subscription helps most. It is real in the two routes where the event source and the wait registration are not ordered by one component: the DBOS trigger and Inngest's `wait_for_event` (https://www.inngest.com/docs/features/inngest-functions/steps-workflows/wait-for-event). Temporal and Restate close it with a small single-writer object, which the author must think to write.
- W5 shows that mz-workflows is reactive only for as long as the case is live. Once the S3 case ends with `ctx.end`, its survey is as stale as the others'. Which of the two outcomes occurs is decided by a race the author does not control. A body that must honour corrections returns without `ctx.end`, and the case stays live until it is stopped.
- W6 is the mirror of I6. mz-workflows sees states, the others see transitions. A terminal state that is later overwritten is invisible to mz-workflows and visible to them.

## 5. Classes D and E: changing membership and tracked entitlements (S9, S10)

Restate and Inngest were not implemented for these. Restate's shape is the feed object of S2c with a reconcile handler. Inngest's is a function per insert with `cancel=` on the delete and a cleanup function, with the limits section 3 lists.

### Size

| | S9 lines | S10 lines | Mechanisms |
|---|---|---|---|
| mz-workflows | 36 | 25 | S9: `cases=` on a relation, `ctx.maintain` with `undo=`, `ctx.commit` for the mail. S10: `ctx.maintain` with `undo=` |
| Temporal | 47 | 36, plus the bridge | An entity workflow with a reconcile loop, Signal-With-Start, an idempotency key per transition, continue-as-new |
| DBOS | 36 | 40 | A trigger with `dbos.enqueue_workflow` and `dbos.send_message`, a workflow ID that carries the transaction, `recv` in a loop, a recorded clock |

These are ties. An entity that reconciles one boolean against one row is a dozen lines in any of the three.

### Interleavings

| | mz-workflows | Temporal | DBOS |
|---|---|---|---|
| F1. Members join | One hold each. **Run** | One hold each. **Run** | One hold each. **Run** |
| F2. A member leaves after its hold | Released once. **Run** | Released once. **Run** | Released once. **Run** |
| F3. A member leaves before its hold is sent | Nothing is sent. **Run** | Hold, then release. **Run** (as F4) | Hold, then release, also when the insert and the delete share a transaction. **Run** |
| F4. A member leaves during the hold call | Hold, then release. **Run** | Hold, then release. **Run** | Hold, then release. **Run** |
| F7. A member leaves, is released, and returns with a row equal to the first | Held again. The return is a new stay of the row, so a new case, and it maintains the hold. The engine undid the first hold without the case asking, so a declaration of it runs again under its next issue. **Run** | Not run. A new run under the same workflow ID, as in F5 | Not run. A new workflow, because its ID carries the inserting transaction |
| F5. A member leaves and is recalled again | Held again. The second hold differs from the first by `since`. **Run** | Held again. **Run** | Held again. **Run** |
| F6. A row is deleted and inserted again with no time between | The hold stays. Nothing is sent. **Run** | Hold, release, hold. **Run** | Hold, release, hold. **Run** |
| E1 to E3. Grant, revoke, grant again | Right. The body maintains the grant while the customer is gold, and the engine grants it again under its next issue. No `reissue=`. **Run** | Right. **Run** | Right. **Run** |
| E4. Gold, standard, gold with no time between | No call. **Run** | Revoke, then grant. **Run** | Revoke, then grant. **Run** |
| E5. Downgraded during the grant call | Granted, then revoked. **Run** | Granted, then revoked. **Run** | Granted, then revoked. **Run** |
| E6. Three gold periods | Three grants, two revokes. **Run** | Covered by E1 to E3 | Covered by E1 to E3 |

Findings:

- **No run of S9 or S10 left a stale end state in mz-workflows.** An order recalled, released and recalled again with identical row content is held again (F7), and a customer who returns to gold has the perk again (E3). The trigger race of I8 applies to the DBOS versions in principle and was not run for them.
- mz-workflows sends fewer calls under flapping (F3, F6, E4), because an effect waits out its settle window and a flap inside it cancels out. The Temporal and DBOS programs use no debounce. With one (see "How to read this"), they would send fewer calls too. Not written or run.
- **A cyclic effect needs no bookkeeping.** Every `ctx.maintain` reads which issue of the effect its case uses. After an undo the case did not ask for, that is the next issue, so a body that declares the effect whenever its data says so gets it whenever its data says so. S9 needs no field to tell the periods apart (its `since` is there for the mail), and S10's body is a tier check and one `ctx.maintain`. A case that asked for the undo with `ctx.undo()` keeps the undone issue, and its await raises `EffectUndoneError`. A write that must never repeat is declared with `ctx.commit`, which has no next issue.

## 5b. Class F: a schedule that data cancels (S11)

Dunning: reminders on days 1, 3 and 7 after an invoice's due date and a suspension on day 14, until the invoice is paid. Every framework reaches the outcome. The difference is what each version has to write, and which changes each program, as written, follows.

### Size

| | S11 lines | Mechanisms |
|---|---|---|
| mz-workflows | 48: 44 of Python and the 4 lines of SQL that define `billing.unpaid_invoices` | `cases=` on the unpaid invoices, `ctx.sleep_until` from the due date, `ctx.commit` per reminder, `ctx.maintain` with `undo=` for the suspension |
| Temporal | 53, plus the bridge | A workflow per invoice started by the consumer (`on_invoice`, with `USE_EXISTING` and `REJECT_DUPLICATE`), a `cdc_bridge` subscription to `invoice_payments`, `wait_condition` with a timeout per deadline, a hand-written reinstatement |
| DBOS | 55 | Two triggers (`dbos.enqueue_workflow` on `invoices`, `dbos.send_message` on `invoice_payments`), `recv` with a timeout per deadline, a recorded clock, a hand-written reinstatement |
| Restate (not run) | 59 | Two Kafka-subscribed feed services, a workflow per invoice, a durable promise raced against `ctx.sleep` computed from `ctx.time()`, a hand-written reinstatement |

The mz-workflows program reads `billing.unpaid_invoices`, a view over the two source tables, so its count includes that view's SQL. The test (`tests/examples/test_reactivity_dunning.py`) writes the view's rows directly, so this SQL is counted and not run:

```sql
CREATE VIEW billing.unpaid_invoices AS
SELECT i.invoice_id, i.customer_id, i.amount_cents, i.due_at
FROM billing.invoices i
WHERE NOT EXISTS (SELECT 1 FROM billing.invoice_payments p WHERE p.invoice_id = i.invoice_id);
```

The sizes are close. The schedule is a loop in every version, and the hard part is what happens around it.

### Interleavings

| | mz-workflows | Temporal | DBOS | Restate (not run) |
|---|---|---|---|---|
| G1. Paid before the first reminder | Nothing sent: the row leaves before the first deadline. Reasoned from G2 | Nothing sent. **Run** | Nothing sent. **Run** | Nothing sent. Reasoned |
| G2. Paid between reminders | Reminders sent stay sent, no more go out. **Run** | The same. **Run** | The same. **Run** | The same. Reasoned |
| G3. Suspended, then paid | Reinstated by the suspension's `undo=` when the invoice leaves the unpaid view. **Run** | Reinstated by a hand-written activity after `wait_condition`. **Run** | Reinstated by a hand-written step after `recv`. **Run** | Reinstated by a hand-written step after the promise. Reasoned |
| G4. The payment's change arrives before the invoice's | Not applicable: unpaid is one view, so there is no ordering between two feeds. | Nothing sent: the bridge replays the payment when the workflow subscribes. **Run** | Not applicable: the trigger enqueues the workflow in the invoice's own transaction, before any later payment. A payment for an invoice with no workflow is accepted and sends nothing. **Run** | Not covered by the documentation: `mark_paid` reaches a workflow whose run has not started |
| G5. Finance edits the schedule while invoices wait | Waiting invoices move to the new days: the body read the policy, so it re-runs. **Run** | The program reads the policy once, at the start, so waiting invoices keep the old days. With a re-read before each wait, a deadline already waited on is missed. Reasoned | The same as Temporal. Reasoned | The same as Temporal. Reasoned |
| G6. Billing moves a due date | Followed, the same way. Reasoned from G5 | The program copies the due date in at the start, so the old date counts. With a re-read before each wait, a deadline already waited on is missed. Reasoned | The same as Temporal. Reasoned | The same as Temporal. Reasoned |
| G7. The payment bounces after the workflow ended. Depends on configuration | The invoice is unpaid again, so it re-enters the view and a new case starts. Reasoned from S9's F5, not run | Not dunned again with the configuration used here: `REJECT_DUPLICATE` on an ID per invoice, and a bridge that watches inserts only. Reasoned | Not dunned again with the configuration used here: an ID per invoice, and a trigger on inserts only. Reasoned | Not dunned again with the configuration used here: one run per workflow ID, keyed by invoice. Reasoned |

Following G5 to G7 in the other three is possible: subscribe to the policy and invoice rows, recompute the deadline on every change, and key the workflow by the unpaid period instead of the invoice. Each is more routing and more state in the workflow. G7 was checked against one configuration per competitor, and none of these variants was written.

Findings:

- **"Unpaid" is a view in mz-workflows and a protocol elsewhere.** The other three rebuild it from two change streams, with a start route, a cancel route and an ordering assumption between them. Here the scenario's tables are plain OLTP tables. In practice "this account is overdue" or "this customer should be suspended" is usually derived: invoices joined with payments, credits, disputes and contract terms across several services. In mz-workflows that derivation is the cases view, kept current by Materialize. In the others it has to run somewhere before the feed, and its changes have to be routed as events.
- **Deadlines that come from data follow the data in the mz-workflows program.** The other programs read the schedule and the due date at the start. A re-read before each wait would follow later deadlines and still miss a change to the deadline being waited on, unless the change also wakes the wait.
- **The suspension's lifecycle is declared once.** Everywhere else the workflow stays alive after suspending only to reinstate by hand.

## 6. Where reacting does not help, or hurts

- **Class G, fast agent loops.** Each model or tool turn is at least one pass through the engine, where a replay engine does a local write. Reads of other teams' data are incidental to a chat turn, so reaction buys nothing. mz-workflows is the wrong tool.
- **Class H, pipelines.** S6 and S7 read nothing that changes. The mz-workflows versions are of comparable length (44 lines against 20 to 47 for S6, 67 against 34 to 56 for S7, by the uniform count) and gain nothing from reaction. Each loop iteration is an engine pass.
- **Class I, decisions that must not be revised.** In a replay engine a value read in a step stays read. In mz-workflows the author must put it in a `@wf.step`, and a read left outside one is revised silently. The default is the opposite of what this class needs.
- **Uptime targets.** One runtime with no failover. Temporal, Restate and DBOS run several workers that take over each other's work.
- **Irreversible effects.** A mail that has been sent stays sent when the decision behind it is revised (section 3).
- **Transitions.** A state that is overwritten before the body runs was never seen (I6, W6). An audit trail of every chargeback, or a reaction to each one, needs an event log, not a current-value read.
- **Sources without a change feed.** A SaaS API has no replication slot. Every framework polls it, mz-workflows included.
- **Rules that fail silently.** "Return to withdraw" is not checked: a body that waits on an answer instead of returning holds a refund without an error (a run that waits only for time is accepted as the decision, so it holds nothing). "Return `ctx.end` only when nothing more should be seen" is a second: a body that ends early stops reacting, as W5 shows.

## 7. What depends on the model in `formal/MODEL.md`

Every mz-workflows result is a test on the engine. None was checked rule by rule against `formal/MODEL.md`. That file lists as not modelled: cancellation, approvals and tool calls (a model's among them), and loops. Its checks model one kind of effect and finishing on request. The rules for `ctx.maintain`, `ctx.commit`, `ctx.end` and stays are stated there as superseding the checked ones and are not checked yet. So these results rest on engine behaviour the checks do not cover:

- I2: an approval request that leaves the queue and returns with its answer.
- F2, F3, F4, F6 and F7: a case that is one stay of a row in the case relation, ends when the row leaves, and is followed by a new case when the row returns.
- I5 and E6: a maintained refund or grant that stays live after a plain return, and a committed mail that is sent once per case.

These rest on rules the checks do state: withdrawal by a completed run that omits an effect (I3), the undo of a confirmed orphan (I4, I5, E2), an undo that is not sent once a case owns its target again (I6), and the next issue of an effect the engine undid, declared again by a case that did not ask for the undo (E3, F7).

## 8. Summary

**Where reacting to data makes the program simpler.** One class: a multi-step decision that must be revised while it is in flight, with effects to withdraw or undo (class A). There mz-workflows is 29 lines against 98 to 192, and six mechanisms the author never writes, for programs whose reversal windows differ (section 3). The saving is not the change feed. With a feed allowed, the other frameworks' S2 barely shrinks, because the bulk is the handler, the re-check before acting, the withdrawal, the compensation branch and the watch after the effect.

**Where it makes the program safer, not shorter.** Waits on data (class B) and anything fed by a trigger or a wait-for-event. Two races were found: a change that commits around a workflow's start (I8, run, DBOS trigger) and a change that lands between a check and the registration of a wait (W3, run for DBOS, documented by Inngest). Both come from a read and a subscription being two operations. In mz-workflows they are one. Temporal and Restate avoid both with a single-writer object, at the cost of writing it.

**Where it makes no difference to the program.** Waits, changing membership and tracked entitlements, once a change feed exists (classes B, D, E): 22 to 47 lines in every framework. Shared work (class C), which is identity. Agent loops and pipelines (classes G, H).

**Where it hurts.** A case is reactive only while it is live, so a body that returns `ctx.end` too early misses a correction (W5). Irreversible effects are sent for decisions that are later revised. Transitions shorter than a settle window are invisible. Decisions that must stand need an explicit step.

**What is not shown.** Restate and Inngest were not run. No program uses its framework's flow control. The SQL of `billing.unpaid_invoices` is counted for S11 and not run. The mz-workflows tests write source rows directly and do not exercise a Postgres source. Debezium and Kafka were not run for Temporal. No crash was injected in any interleaving. Each scenario was written by one author, who knows mz-workflows best, and the S2 body is the product of an API revised against this scenario. Lines of code are a weak proxy for difficulty.

**On the paper's claim.** No shipping durable-execution engine was found that re-runs a workflow body when a row it read changes. That part stands. Two things narrow it:

1. The observable behaviour is reachable elsewhere. Every interleaving of S3c, S9 and S10 has the same end state in Temporal and DBOS with a documented feed. What is new is that the read is the subscription and the decision is re-derived, not that others cannot react.
2. Outside durable execution, re-evaluation on change with retraction of outputs is established (unverified, read from each project's documentation): Pathway emits retractions to its sinks (https://pathway.com/developers/user-guide/introduction/concepts), Crossplane reconciles external resources against declared state and deletes them with their declaration (https://docs.crossplane.io/latest/managed-resources/managed-resources/), Camunda 8 conditional events re-evaluate on variable changes and can cancel the attached activity (https://docs.camunda.io/docs/components/modeler/bpmn/conditional-events/), and Dagster re-materializes an asset when a dependency updates (https://dagster.io/docs/guides/automate/declarative-automation). None of these is an imperative workflow body with at-most-once external effects and declared compensation.

A claim this evidence supports: mz-workflows is, to our knowledge, the first durable-execution system in which a read is a subscription and a completed run's omissions withdraw or undo its earlier effects. For decisions revised in flight this removes most of the program. For waits and tracked state it removes a class of registration races and little code.
