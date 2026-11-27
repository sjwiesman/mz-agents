# Temporal (Python SDK) notes

Built against `temporalio` 1.35.0. Shared wiring is `activities.py` (activities used by several scenarios, retry presets, task queue) and `worker.py` (one worker hosting every workflow and activity). Line counts exclude imports and blank lines but include docstrings and comments. Shared files add 61 (`activities.py`) and 31 (`worker.py`).

Setup outside the code: a Temporal cluster (self-hosted or Cloud), a worker process, and one custom search attribute (`AwaitingApproval`, Bool) registered on the namespace.

All seven were smoke-tested with stubbed services: S1, S2 and S4 on the local dev server (`WorkflowEnvironment.start_local`), the rest on the time-skipping test server.

## S1. Refund with approval

- **LOC:** 96
- **Difficulty:** 2
- **How it works:** One workflow per ticket (`ticket:{ticket_id}`). The DB reads, the model call, the refund and the email are activities, so their results are recorded in history and replay reuses them. The reviewer answers through an update `decide` whose validator rejects clicks when the case is not waiting. `workflow.wait_condition(..., timeout=4h)` turns no answer into a decline.
- **Gaps and workarounds:** The refund is exactly once because the idempotency key is `refund:{workflow_id}`, which is stable across retries. The email is not: `mail.send` has no key, and activities run at least once, so a worker crash between `send` returning and the completion reaching the server sends two emails. No framework feature closes that window. The reviewer's queue is a visibility query on a custom search attribute, which is eventually consistent (usually under a second).
- **Mid-flight change cost:** High in care, low in operations. Code that runs before a waiting point must replay identically for the 1,000 waiting cases. Changing the limit rule outright would make a waiting case replay to "refund now" where history says "timer started", and the worker would fail those workflow tasks with a nondeterminism error. The author wraps the change in `workflow.patched("limit-counts-prior-refunds")` (shown in the file). Waiting cases keep the old branch and new cases take the new one. Once no old cases remain, the author switches to `workflow.deprecate_patch` and later deletes the old branch. If the business wants the waiting cases themselves re-evaluated under the new rule, `patched` does not do it, because they already passed that line. The author adds a signal or update that re-checks the rule, or resets the workflows to an earlier event in bulk. The limit value itself is read by an activity, so changing the number in the table needs no code change and is picked up by new cases only. Replay tests against exported histories (`Replayer`) are the standard guard and worth adding to CI.

## S2. React to a chargeback

- **LOC:** 165
- **Difficulty:** 4
- **How it works:** Next to the main flow, the workflow runs a watcher loop that executes a heartbeating activity. The activity polls `payment_state` every 10 s and returns when `open_chargeback` differs from the value the workflow last saw, or after a 1 h budget so it can be restarted cleanly. The main flow waits on conditions that include the flag. An open chargeback before the refund withdraws the approval (clears the search attribute, validator starts rejecting) and holds the case. If it clears, the case resumes with a fresh approval request. A chargeback in the 60 days after the refund triggers `reverse_refund`.
- **Gaps and workarounds:** Temporal cannot observe a database, and the payments team cannot signal. The choice is polling, with latency up to the 10 s interval plus a workflow task, and one long-lived activity slot and one DB query per 10 s per open case. The alternative is a CDC consumer that turns row changes into signals, which is a separate service Temporal does not provide. The refund activity re-reads the flag right before paying to shrink the race, and the post-refund watch catches what slips through. The reversal window must be bounded (60 days here), and each watch cycle adds a few history events, about 4,000 over 60 days. The spec's "reply that a chargeback is in progress" and "flip back to false, carry on" conflict slightly. This implementation sends the chargeback notice once, holds up to 7 days, and resumes if the flag clears.

## S3. Wait for a data condition

- **LOC:** 58
- **Difficulty:** 3
- **How it works:** Reship (idempotency key from the workflow id), then one activity `check_delivered` that raises while the status is not `delivered`. Its retry policy has a fixed 15 minute interval and its schedule-to-close timeout is the 7 day deadline. Success sends the survey, timeout sends the apology.
- **Gaps and workarounds:** Again polling, because the carrier integration cannot signal. This is Temporal's recommended pattern for infrequent polls: retries are not written to history, so a waiting case costs one scheduled activity in history, about 670 short activity tasks and DB reads over 7 days, and no worker memory between attempts. Latency is up to 15 minutes. A shorter interval multiplies DB reads across all waiting cases. The deadline can surface as a timeout or as the last `NotDelivered` failure, depending on whether the next retry would land after it, so the code checks both.

## S4. Shared child work and deduplicated effects

- **LOC:** 126
- **Difficulty:** 3. The score counts the get-or-create through an activity. Cross-ticket refund deduplication is not a feature Temporal claims, so it is not counted.
- **How it works:** The fraud review is a standalone workflow with id `fraud-review:{customer_id}`. A ticket that needs it runs an activity that calls `execute_update_with_start_workflow` with `WorkflowIDConflictPolicy.USE_EXISTING`: the first ticket starts the review, the rest attach, and the `verdict` update returns once the model has answered. The review stays open for 24 h to serve tickets opened later. Refunds use the key `refund:{order_id}:{amount_cents}` so two tickets deciding the same refund present the same key to the provider.
- **Gaps and workarounds:** A child workflow is the obvious tool and does not fit. Starting a child with a running id fails, child starts accept no conflict policy, a ticket cannot await the result of a workflow it did not start, and the child would die with the starting ticket unless `ParentClosePolicy.ABANDON` is set. Workflow code also cannot call signal-with-start or update-with-start, so the get-or-create has to happen in an activity that holds a `Client`. That works, but it is a layer of indirection a reader must know the reason for. Refund dedupe across tickets is not something Temporal claims. It rests on the provider's 24 h idempotency window and on both tickets deriving the same key. Two tickets more than 24 h apart, or deciding different amounts, refund twice. A Temporal-level guard (a refund workflow per `(order, amount)` with `REJECT_DUPLICATE`) would last only as long as namespace retention and needs the same activity trick.

## S5. An agent loop with tools

- **LOC:** 92
- **Difficulty:** 2
- **How it works:** One workflow per conversation, created on the first message by signal-with-start. The `user_message` signal appends to a queue (deduped by message id), and the run loop answers one message at a time with up to 8 model turns. Each model call and tool call is an activity, so a crash replays completed calls from history. `@workflow.init` gives signal handlers the state before `run` starts.
- **Gaps and workarounds:** Each model call writes the full chat history as activity input, so history grows quadratically. The workflow continues-as-new when the server suggests it and the queue is empty, carrying history, queue and recent message ids. The carried state is itself one payload, bounded by the 2 MB payload limit, so a very long conversation needs summarization or external storage for the transcript. Email is at least once, as in S1.

## S6. Paginated accumulation

- **LOC:** 58
- **Difficulty:** 2
- **How it works:** One activity per page, returning per-currency sums and the next cursor rather than the invoices. A crash on page 150 replays pages 1 to 149 from history and refetches only page 150. The run continues-as-new every 50 pages with the cursor and totals, then emails once at the end.
- **Gaps and workarounds:** None of substance. Returning sums instead of invoices is a deliberate choice to keep history small, and 200 pages would fit in one run anyway. Once-per-month is enforced by the workflow id `statement:{customer}:{month}` with `REJECT_DUPLICATE`, which lasts as long as namespace retention.

## S7. Saga across three bookings

- **LOC:** 65
- **Difficulty:** 2
- **How it works:** Book in order with keys `{workflow_id}:book:{step}`, pushing each reference onto a list. `PermanentFailure` is listed in `non_retryable_error_types`, so a refusal surfaces at once as an `ActivityError`. The handler cancels the booked steps in reverse with retries that never give up, then emails the traveller.
- **Gaps and workarounds:** A booking that hits its 15 minute overall deadline has an unknown outcome and no reference, so it cannot be compensated automatically. The idempotency key is what support uses to find it. Plain Python control flow is the whole saga, with no framework helper needed.

## S8. The code changes while 1,000 cases wait

- **LOC:** 108. It restates S1's whole workflow class, because the new version replaces the old one under the same workflow type.
- **Difficulty:** 3
- **How it works:** `s8_rollout.py` is version 2 of `RefundWorkflow`, registered on the worker in place of the S1 class. The new rule sits behind `workflow.patched("gold-tier-limit")` where S1 decides whether to ask, so new cases take it and a waiting case replays to the old branch, since its history has no marker there. A waiting case has already passed that line, so a new signal, `tier_rule_changed`, wakes it. The approval wait becomes a loop: on the signal it loads the customer's tier with a new activity, approves itself when the refund is now under the doubled limit, and otherwise waits again for what is left of the deadline its first wait fixed. The first wait is S1's single timer of the full timeout, so replay matches. The model is not asked again, because replay reads its answer from history.
- **What the operator runs:** a rolling restart of every worker onto the new code, then one batch signal, `temporal workflow signal --name tier_rule_changed --query 'WorkflowType="RefundWorkflow" AND ExecutionStatus="Running" AND AwaitingApproval=true' --reason "gold tier limit" --yes`. Later, once no case started on version 1 is open, `workflow.deprecate_patch` and then deleting the old branch.
- **Gaps and workarounds:**
  - The signal must go out only after every worker runs version 2. A version 1 worker that processes it has no handler and produces no commands, and a version 2 worker that later replays that history produces a cancelled timer and an activity there, which fails the task with a nondeterminism error.
  - Nothing previews what the change does to the waiting cases. Replay tests against exported histories (`Replayer`) check that it is deterministic, not what it decides.
  - The author writes three mechanisms for one rule change: a patch, a signal handler and a deadline loop.
  - Temporal also documents Worker Versioning, which assigns workflows to worker deployment versions. This S8 uses patching. Whether Worker Versioning removes the patch, the signal or the ordering hazard above was not checked (unverified).
- **Sources:** [Versioning, Python SDK](https://docs.temporal.io/develop/python/versioning) for `workflow.patched` and `workflow.deprecate_patch`. [`temporal workflow` CLI reference](https://docs.temporal.io/cli/workflow) for `signal` with `--query`, `--reason` and `--yes`.

## Strengths

1. **Ordinary code is the durable state.** Loops, `try/except`, local lists and `asyncio` tasks survive crashes because the event history replays them. S5, S6 and S7 read like non-durable code with activity calls swapped in.
2. **A rich message vocabulary.** Signals, queries, updates with validators, search attributes and signal/update-with-start covered every human and event interaction here. The update validator in S1 and S2 gives the reviewer a synchronous "this request was withdrawn" with no extra state.
3. **Timers, timeouts and retries are first class.** `wait_condition(timeout=...)`, schedule-to-close deadlines and declarative retry policies expressed the 4 hour approval, the 7 day delivery deadline, and S3's poll with no hand-written scheduling.

## Pains

1. **Blind to data.** Temporal reacts only to calls made to it. S2 and S3 had to poll the database from activities, paying in latency, DB load and worker slots per waiting case, or would need a separate CDC-to-signal service.
2. **Determinism is the author's burden.** Every change to code that sits before a waiting point needs `workflow.patched` and replay testing, and waiting cases cannot adopt new logic without extra signals or resets. The sandbox and the pass-through imports are further rules to learn.
3. **Cross-workflow coordination is awkward and dedupe is not built in.** S4 needed an activity holding a `Client` to get-or-create a shared workflow, because child workflows cannot attach to an existing id. Effects shared across workflows are deduplicated only by the downstream service's idempotency key, and non-idempotent effects like email stay at least once everywhere.

## Reactive scenarios with a change feed (S2c, S3c, S9, S10)

Written for `REACTIVITY.md`, which has the interleaving tables. Lines are counted without imports, blank lines, comments or docstrings.

- **The route.** Temporal ingests no change data. `cdc_bridge.py` (75 lines) is the consumer's logic and `RowWatch`, one workflow per (table, key) that holds the row's latest value and forwards it to subscribers as a signal. The consumer and the subscribers both reach it with Signal-With-Start (https://docs.temporal.io/sending-messages). A visibility query for "the workflows of this order" was rejected: "Treat Visibility as eventually consistent" (https://docs.temporal.io/visibility). In front of the consumer sit logical replication, Debezium and a Kafka topic per table, none of which was run.
- **S2c** (`s2c_chargeback_signal.py`, 117 lines). S2 with the polling activity replaced by a subscription and a signal handler. The re-read of the flag in the refund activity stays, because a signal is as fresh as the pipeline.
- **S3c** (`s3c_delivery_signal.py`, 25 lines). `wait_condition` on the signalled status with a seven-day timeout.
- **S9** (`s9_recall_hold.py`, 47 lines). One workflow per order, started and signalled by the consumer with Signal-With-Start, reconciling "held" with "recalled".
- **S10** (`s10_gold_perk.py`, 36 lines). One workflow per customer, reconciling "granted" with "gold" for a year, with continue-as-new.
- **Verified.** `comparisons/races/test_temporal.py`, 12 tests on the time-skipping test server. The test calls `cdc_bridge.on_change` where the Kafka consumer would.
- **Found.** Every interleaving ends in the state the scenario asks for. The workflow acts on each signal, so a flag that opens and clears at once reverses the refund, and a status that is `delivered` and then `lost` sends the survey. A new subscriber gets the watch's last value, which can be older than the value the workflow just read while the pipeline lags.

## S11. Dunning: a schedule that a payment cancels

- **Lines:** 53, plus the shared bridge (one more topic in `consume`).
- **How it works:** `on_invoice`, called by the consumer for each insert into `invoices`, starts one workflow per invoice with `USE_EXISTING` (a redelivered event attaches) and `REJECT_DUPLICATE` (a late redelivery cannot dun a finished invoice again). The workflow subscribes to its row in `invoice_payments` through `cdc_bridge`, then races each deadline against the payment with `wait_condition(timeout=...)`. After suspending it waits for the payment and reinstates by hand.
- **Gaps and workarounds:** The policy and the due date are read once, so an edited schedule or a moved due date does not reach waiting invoices. A bounced payment after the workflow ended starts nothing, because the ID rejects a second run and the bridge forwards inserts only. Following either needs more subscriptions and a recomputation loop.
- **Verified:** `comparisons/races/test_temporal.py`, four tests on the time-skipping test server: paid after the first reminder, suspended then paid, paid before the workflow subscribes (the bridge replays it), and a late redelivery rejected.
