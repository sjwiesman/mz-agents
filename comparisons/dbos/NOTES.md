# DBOS Transact (Python)

Written against `dbos` 3.4.0, all async. DBOS is a library: workflows run inside the application process and checkpoint to a system database (Postgres in production, SQLite for development). There is no separate server. `app.py` constructs `DBOS(config=...)`, calls `DBOS.launch()` (which recovers pending workflows of the same application version), registers the three queues and applies the two poller schedules.

Importing the scenario modules needs no database. `@DBOS.workflow` and `@DBOS.step` write into a global registry that the instance picks up when it is constructed. Queues and schedules live in the system database in 3.x (`DBOS.register_queue`, `DBOS.apply_schedules`), so they are declared after launch, not at import.

Lines of code exclude imports and blank lines. The first number counts comments and docstrings, the second does not. S2 to S7 reuse helpers from `s1_refund.py` (loading, model call, refund, email), so their counts exclude those. `app.py` is 46 / 30.

Two caveats that apply to every scenario:

- A step is checkpointed after it returns. A crash after `mail.send` succeeded and before the checkpoint commits sends the mail again. "Exactly once" email is at-least-once with a narrow window, as in any framework without an idempotent mail API. The email step is therefore not retried.
- The default serializer is pickle. Renaming or reshaping a dataclass that sits in a checkpoint (`Order`, `Remedy`, `ChatMessage`) breaks replay of in-flight workflows.

**`@DBOS.transaction` and the shared Postgres.** 3.x removed `@DBOS.transaction`. Its replacement is a datasource (`SQLAlchemyDatasource` / `AsyncSQLAlchemyDatasource`) whose `.transaction()` decorator commits the user's SQL and the step checkpoint in one Postgres transaction, giving exactly-once writes to tables in that database. The datasource is built by `create(...)`, which connects and migrates, so its decorator cannot be applied at import without a database. None of these scenarios use it. The `db` functions are the read API, reads are idempotent so a step is enough, and nothing writes to the other teams' tables. Putting the system database in the same Postgres as `orders` and `payment_state` does not help S2 or S3 either. DBOS's LISTEN/NOTIFY wakes workflows only for writes to its own `dbos` schema (messages, events), and no public API turns a change in a user table into a workflow message. A trigger on `payment_state` could `NOTIFY`, but it needs DDL on a table we do not own and a listener process outside DBOS to translate the notification into `DBOS.send`.

## S1. Refund with approval

- **LOC:** 87 / 74 (includes the reviewer inbox query and the `decide` entry point)
- **Difficulty:** 1
- **How it works:** `submit_ticket` starts `handle_ticket` under `SetWorkflowID("s1-ticket-<id>")`, so a redelivered ticket attaches to the running workflow. Each read, the model call, the refund and the email are steps. Above the limit the workflow marks itself `awaiting_approval` in its workflow attributes and blocks in `DBOS.recv_async("approval", timeout_seconds=4h)`. The reviewer UI lists pending approvals with `list_workflows(attributes={"awaiting_approval": True})` and answers with `DBOS.send_async`. The refund key is `refund-<ticket_id>`.
- **Gaps and workarounds:** None of substance. `recv` returns `None` on timeout, which reads naturally as "declined". The timeout is one checkpoint, and a waiting workflow costs nothing until it wakes. Workflow attributes make the reviewer inbox a query over the system database, with no extra table. A decision that arrives after the timeout sits unread in the mailbox, which is harmless.
- **Mid-flight change cost:** By default the application version is a hash of all workflow source, and a process only recovers workflows of its own version. Any edit to any workflow therefore strands in-flight workflows on the old code. `app.py` pins `application_version` so that edits are an explicit decision. The 1,000 waiting cases already checkpointed the old limit and the old decision, and they are blocked in `recv` inside a live process, so new code does not reach them unless that process restarts. The author has these options:
  - Bump the version and keep the old executors running until the old cases drain. Here that is at most four hours, because the wait is bounded. The new rule never applies to them.
  - Keep the version and gate the new logic with `if await DBOS.patch_async("limit-v2")`. Restarted processes recover the waiting cases onto the new code. `patch` returns False for them, because their history has another checkpoint at that position, so they keep the old branch. Nothing else may be reordered before the wait. Once they drain, `deprecate_patch` and later deletion clean up.
  - If the new rule must reach the waiting cases, script it. List them with `pending_approvals()` and either `decide(..., True)` for the ones the new limit would auto-approve, or `DBOS.fork_workflow(id, start_step=<auto_limit step>, application_version=<new>)` to re-run them from the decision on the new code, then cancel the originals. A fork gets a new workflow ID, which is why the refund key uses the ticket ID and why `decide` sends with `send_to_forks=True`. `auto_upgrade`, which re-enqueues pending workflows onto the latest version, is a Transact Enterprise feature and does not change the fact that replay must be compatible.

## S2. React to a chargeback

- **LOC:** 153 / 127
- **Difficulty:** 4
- **How it works:** The ticket workflow is started with attributes `{watch_chargeback, order_id, chargeback}`. A scheduled workflow, `poll_chargebacks`, runs every 15 seconds. It lists pending ticket workflows by attribute, reads `payment_state` for each in one step, and sends a `{"kind": "chargeback", "open": ...}` message to every workflow whose `chargeback` attribute differs from the table. Approvals and chargeback changes share the topic `ticket`, so the approval wait is one `recv` loop against a durable deadline. An open chargeback hides the request from reviewers (attribute `awaiting_approval = False`) and ignores decisions. A close reposts it. The refund step re-reads `payment_state` and refuses if a chargeback is open, which lets a chargeback that cleared carry on as in S1. After the refund the workflow keeps waiting on the same topic for 120 days and calls `reverse_refund` (key `reverse-<ticket_id>`) if a chargeback opens.
- **How the change arrives and latency:** By polling, through DBOS's own scheduler. Latency is up to one poll interval (15 s) plus LISTEN/NOTIFY delivery of the message, which is milliseconds.
- **Gaps and workarounds:**
  - DBOS cannot observe a table it does not own. The options were: polling in a scheduled workflow (chosen), polling inside each ticket workflow (two checkpoints per poll per case, so 120 days of post-refund watching grows each workflow's history by thousands of rows), a trigger with LISTEN/NOTIFY (DDL on the payments team's table plus a listener outside DBOS), or CDC. DBOS has a built-in Kafka consumer (`@DBOS.kafka_consumer`), so Debezium on `payment_state` into Kafka into a workflow is a short path on the DBOS side, but Debezium and Kafka are infrastructure the user must run.
  - `recv` waits on one topic. There is no select across topics or across a message and a timer other than the timeout, so approvals and chargeback changes are multiplexed onto one topic with a hand-written message protocol.
  - Messages queue while the workflow is busy, so a chargeback "open" can be stale by the time it is read. The workflow re-reads the table before reversing. A chargeback that opens between the refund step's read and the refund is caught by the post-refund watch.
  - Cost: each tick runs one workflow (5,760 a day), one `list_workflows` query whose attribute filter is a JSON containment test, and one point read per watched ticket. The 120-day post-refund window makes that about 690,000 reads per refunded ticket at 15 seconds. A second, hourly schedule for refunded tickets (another attribute) would cut that, at the cost of another schedule. Poller workflow rows also need a retention policy (`DBOS.delete_workflows` or Conductor).

## S3. Wait for a data condition

- **LOC:** 49 / 39
- **Difficulty:** 3
- **How it works:** After `carrier.reship` (key `reship-<ticket_id>`), the workflow records its tracking number in its attributes and blocks in one `recv("delivered", timeout_seconds=7 days)`. The `poll_deliveries` schedule reads `shipments.status` for every waiting tracking number and sends `True` once it is `delivered`. The send uses the key `delivered-<workflow_id>`, so later ticks cannot deliver twice. A timeout sends the apology.
- **Gaps and workarounds:** Polling again, for the same reason as S2. Per waiting case the cost is one point read per tick and no checkpoints while waiting: the whole seven-day wait is one `recv` checkpoint. The simpler per-case loop (`DBOS.sleep_async(interval)` then a read step) needs no poller but writes two checkpoints per poll, about 2,000 per case at a five-minute interval, and replay walks all of them. Latency is up to one poll interval.

## S4. Shared child work and deduplicated effects

- **LOC:** 70 / 56
- **Difficulty:** 2
- **How it works:** The fraud review is enqueued on `fraud_reviews` with `SetEnqueueOptions(deduplication_id="fraud-<customer_id>", duplication_policy="return-existing")`. The first ticket starts it, and every other ticket that asks while it is queued or running gets a handle to the same workflow and reads the verdict with `get_event`. The refund is a child workflow on the `refunds` queue with the workflow ID `refund-<order_id>-<amount>`. A second ticket deciding the same amount attaches to the existing workflow and awaits its result, and the payment provider receives the same idempotency key as a second line of defence.
- **Gaps and workarounds:**
  - DBOS has no notion of "the customer's open tickets". A deduplication ID is released when the workflow finishes, so the review publishes its verdict as an event and then sleeps for 24 hours to keep holding the ID. Tickets opened in that window share the verdict. A ticket opened later triggers a fresh review. Matching the spec exactly would need a reference count of open tickets, which is more code than it is worth.
  - A workflow ID is permanent, while the payment provider forgets keys after 24 hours. A legitimate second refund of the same amount on the same order would attach to the old one. Adding a time bucket to the ID would trade that for a boundary race.
  - A verdict that does not arrive within an hour is treated as "high", which fails closed.

## S5. An agent loop with tools

- **LOC:** 50 / 42
- **Difficulty:** 2
- **How it works:** Each user message is enqueued as its own workflow (ID `chat-<conversation>-<message>`, so redelivery is a no-op) on the `chat` queue, partitioned by conversation with `partition_concurrency=1`, so messages of one conversation run one at a time in order. The workflow loads the history as the output of the conversation's latest successful message workflow (`list_workflows` with an attribute filter, checkpointed as a step), runs up to eight model turns, each model call and tool call a step, emails the answer once and returns the extended history.
- **Gaps and workarounds:** Using workflow outputs as the history store avoids an extra table, but every message stores the whole history, so storage grows quadratically with conversation length. A long conversation would want an application table written through a datasource transaction, which DBOS supports but which needs a database at import time to declare. A message whose workflow fails is dropped from the history.

## S6. Paginated accumulation

- **LOC:** 26 / 20
- **Difficulty:** 1
- **How it works:** A `while` loop calls the `fetch_page` step until the cursor is null and sums totals per currency in a local dict. Each page is a checkpoint, so after a crash on page 150 replay returns pages 1 to 149 from the system database without calling the service. The workflow ID `statement-<customer>-<month>` dedupes the request.
- **Gaps and workarounds:** None. Two hundred checkpointed pages is a few hundred kilobytes of pickled invoices in the system database, and replay reads them back in order.

## S7. Saga across three bookings

- **LOC:** 41 / 34
- **Difficulty:** 1
- **How it works:** Plain `try`/`except` around three booking steps, each with key `<trip_id>-<step>`. Bookings retry transient errors and stop immediately on `PermanentFailure` (`should_retry`). Each success pushes its cancel step on a list. On failure the list is unwound in reverse, with generous retries on the cancels, and the traveller is emailed. Replay rebuilds the list after a crash because the booking results are checkpoints.
- **Gaps and workarounds:** A step that exhausts its retries raises `DBOSMaxStepRetriesExceeded`, which the saga also treats as permanent. In that case the booking may have succeeded on an attempt whose response was lost, and there is no reference to cancel it with. That is a property of the travel API, not of DBOS.

## S8. The code changes while 1,000 cases wait

- **LOC:** 79 / 54. It reuses S1's steps, inbox query and keys, and restates the workflow and the approval wait.
- **Difficulty:** 3
- **How it works:** `s8_rollout.py` is version 2 of `s1.handle_ticket`, replacing the S1 function under the same workflow name and the same pinned `application_version`, so a restarted process recovers the waiting cases onto it. The rule sits behind `await DBOS.patch_async("gold-tier-limit")` where S1 loads the limit, so new cases take it and a recovered case, whose history has another checkpoint there, keeps the old branch. A waiting case has already passed that point, so `poke_waiting_cases` sends every case in the reviewer inbox a `{"recheck": true}` message on the approval topic. Version 2 reads it as "check again": a gold case now under the doubled limit approves itself and refunds, and any other case waits again. The model is not asked again, because its step replays from its checkpoint.
- **What the operator runs:** a rolling restart of every process onto the new code, which recovers the pending workflows of the pinned version, then `poke_waiting_cases()` once. Later, `DBOS.deprecate_patch` and then deleting the old branch.
- **Gaps and workarounds:**
  - The poke must go out only after every process runs version 2 and has recovered its cases. A version 1 process reads the message as a decision, finds no `approved` field and fails the workflow.
  - The second wait needs the first wait's deadline, which version 1 never recorded. `seconds_left` counts from the workflow's creation time, a few seconds before the wait began, so the deadline does not restart but ends slightly early.
  - `DBOS.fork_workflow(id, start_step, application_version=...)` is the other documented way to move a case. It re-runs the case from a step on new code under a new workflow ID and needs the original cancelled. It would re-run the approval wait with a fresh four-hour timeout, which S8 forbids, so it is not used.
  - Nothing previews what the change does to the waiting cases.
- **Sources:** [Upgrading workflow code](https://docs.dbos.dev/python/tutorials/upgrading-workflows) for `patch`, `patch_async`, `deprecate_patch`, application versions and recovery by version. [DBOS methods and variables](https://docs.dbos.dev/python/reference/contexts) for `recv_async`, `send_async` with `idempotency_key`, `fork_workflow`, `get_workflow_status_async` and `WorkflowStatus.created_at`.

## Strengths

1. **Built-in deduplication everywhere.** Workflow IDs, queue deduplication IDs with `return-existing`, per-destination send idempotency keys and partitioned queues made S4 and S5 short, with no custom objects or tables.
2. **Workflow state is queryable.** Attributes plus `list_workflows` gave S1 a reviewer inbox and gave the S2 and S3 pollers their watch lists without an extra table. Everything lives in ordinary Postgres tables an operator can inspect.
3. **Cheap, simple waits and plain Python.** A `recv` or `get_event` with a timeout costs one checkpoint however long it waits, steps are decorated `async` functions, and S6 and S7 read like non-durable code.

## Pains

1. **No way to wait on data it does not own.** Even sharing a Postgres with the source tables, DBOS can only be woken by its own writes. S2 and S3 each need a scheduled poller, a change-detection protocol over workflow attributes, and a retention policy for the poller's own workflow rows.
2. **Versioning is coarse.** The default version is a hash of all workflow source, so any edit strands in-flight workflows on old executors. The alternatives are `patch` (careful replay-compatible branching), `fork_workflow` (new workflow IDs, so keys and message senders must be designed around it) or the enterprise `auto_upgrade`.
3. **One mailbox, one topic per wait.** `recv` cannot select over several topics, so S2 multiplexes approvals and chargebacks onto one topic, re-checks stale messages by hand, and drives the deadline loop with a durable clock step.

## Reactive scenarios with triggers (S2c, S3c, S9, S10)

Written for `REACTIVITY.md`, which has the interleaving tables. Lines are counted without imports, blank lines, comments or docstrings, and the trigger SQL counts.

- **The route.** `dbos.send_message` and `dbos.enqueue_workflow` are PL/pgSQL functions for triggers, callable only "from code running in the same database" (https://docs.dbos.dev/explanations/system-tables). Each scenario has a `TRIGGER_SQL` constant: DDL on the other team's table, 11 to 18 lines. The message is inserted in the transaction that fires the trigger. `send_message` raises when its destination does not exist (`dbos/_migration.py`, 3.5.0), and an error in a trigger aborts the other team's write, so the triggers select only existing workflows.
- **S2c** (`s2c_chargeback_trigger.py`, 31 lines, and the 89-line workflow of S2 unchanged). The trigger replaces the poller. It finds workflows by ID, so the ID carries the order.
- **S3c** (`s3c_delivery_trigger.py`, 36 lines). The workflow registers its tracking number as an attribute, reads the status, waits in `recv`, and reads the status again at the deadline.
- **S9** (`s9_recall_hold.py`, 36 lines). An insert enqueues a workflow, a delete messages it.
- **S10** (`s10_gold_perk.py`, 40 lines). One workflow per customer that applies each tier change in order.
- **Verified.** `comparisons/races/test_dbos.py`, 13 tests on Postgres 16 with the real triggers.
- **Found.** A trigger sees the workflows that exist when it fires, and a workflow sees the rows committed when it reads. A transaction that writes before the workflow starts and commits after its last read is seen by neither. In S2c the refund then stands with a chargeback open (`test_i8_change_commits_around_the_workflow_start`). In S3c the delivery is found only by the read at the deadline (`test_w3_delivery_commits_around_the_registration`).

## S11. Dunning: a schedule that a payment cancels

- **Lines:** 55, the trigger SQL included.
- **How it works:** a trigger on `invoices` enqueues one workflow per invoice with `dbos.enqueue_workflow`, in billing's transaction. A trigger on `invoice_payments` sends it `paid` with `dbos.send_message`, selecting only a pending workflow so that a payment for an invoice that is not being dunned does not fail the payments team's write. The workflow races each deadline against `recv` with a timeout computed from a recorded clock, then waits for the payment after suspending and reinstates by hand.
- **Gaps and workarounds:** The policy and the due date are read once, so an edited schedule or a moved due date does not reach waiting invoices. A bounced payment starts nothing: the workflow ID is taken and the triggers fire on inserts. Two more triggers in other teams' tables.
- **Verified:** `comparisons/races/test_dbos.py`, four tests with `dbos` 3.7.0 on Postgres 18: paid before the first reminder, paid between reminders, suspended then paid, and a payment with no waiting workflow accepted.
