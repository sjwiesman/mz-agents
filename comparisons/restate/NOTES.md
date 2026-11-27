# Restate (Python SDK)

Written against `restate-sdk` 1.5.0. Dataclass inputs, outputs and `ctx.run` results need the `serde` extra (`restate-sdk[serde]`, which pulls in dacite). Without it the modules import but fail at runtime on the first dataclass. `app.py` serves every service from one deployment. Running it needs a Restate server (one binary) that the deployment is registered with.

Lines of code exclude imports and blank lines. The first number counts comments and docstrings, the second does not. S2 and S4 reuse helpers from `s1_refund.py` (loading, approval, refund, email), so their counts exclude those.

A caveat that applies to every scenario: `ctx.run` journals a result after the action returns. A crash after `mail.send` succeeded and before Restate recorded it sends the mail again. "Exactly once" email is therefore at-least-once with a narrow window, as in any framework without an idempotent mail API.

## S1. Refund with approval

- **LOC:** 96 / 82 (includes a small `ReviewInbox` object that S2 reuses)
- **Difficulty:** 2
- **How it works:** A `Workflow` keyed by ticket_id runs the steps, each side effect in `ctx.run_typed`. Above the limit it posts the request to a `ReviewInbox` virtual object, then races the durable promise `approval` against `ctx.sleep(4h)` with `restate.select`. The reviewer UI calls the workflow's shared `approve` handler, which resolves the promise. The refund carries the idempotency key `refund:<ticket_id>`.
- **Gaps and workarounds:** None of substance. A refusal from the payment provider is turned into a `TerminalError` inside the action so `ctx.run` stops retrying. The workflow key gives submission dedupe for free.
- **Mid-flight change cost:** Every registration of new code is an immutable deployment, and an invocation stays pinned to the deployment it started on. Changing the limit logic means deploying a new version at a new endpoint and registering it. The 1,000 waiting cases keep running the old code and must be served by the old deployment until they finish, which here is at most four hours because the approval wait is bounded. They already evaluated the old limit before suspending, so the new rule does not reach them. If it must, the author has two options. A script can list the waiting cases (from `ReviewInbox/pending` or Restate's SQL introspection) and call `approve` on those the new rule would auto-approve. Or, on recent Restate servers, the operator can resume invocations on the new deployment through the admin API, which replays the old journal against the new code. That is only safe if the new code issues the same journal entries in the same order up to the wait. There is no in-code patch or version marker API as in Temporal, so a replay-compatible change has to be written by hand, typically by branching on a state flag.

## S2. React to a chargeback

- **LOC:** 165 / 144
- **Difficulty:** 4
- **How it works:** A `ChargebackWatch` virtual object per ticket polls `payment_state` with short invocations that reschedule themselves through delayed sends (`object_send(..., send_delay=...)`), so polling never grows the workflow journal. Each flip of `open_chargeback` is delivered to the workflow as a numbered durable promise (`chargeback-1`, `chargeback-2`, ...), which the workflow races against the approval promise and the four-hour timer. The review request is withdrawn while a chargeback is open and reposted if it clears. Once the refund is issued the workflow finishes and hands the refund to the watcher, which polls hourly for 120 days and calls `reverse_refund` itself.
- **How the change arrives and latency:** By polling. Up to 30 seconds before the refund and up to one hour after it, plus a delayed-send hop. A fresh read right before the refund narrows the pre-refund race, and the post-refund watcher reverses anything that slips through.
- **Gaps and workarounds:**
  - Restate cannot observe a table. The only options are polling (chosen, no extra infrastructure) or a CDC pipeline: Debezium on `payment_state`, Kafka, and a Restate Kafka subscription invoking a handler keyed by order_id, plus an order_id to ticket_id routing object. Restate's Kafka ingress is native, but Debezium, Kafka Connect and Kafka are infrastructure the user must run. That would cut latency to seconds and remove per-case polling.
  - A durable promise resolves once, and the flag can flip back. The numbered-promise protocol is a workaround. Workflow shared handlers cannot write state, so there is no mailbox to push changes into.
  - The chargeback watch has to end somewhere. 120 days at one poll per hour is 2,880 tiny invocations per refunded ticket. Before the refund a case costs one invocation per 30 seconds.
  - The four-hour window also bounds how long a pre-refund case waits for a chargeback to clear. That is a modelling choice the spec leaves open.

## S3. Wait for a data condition

- **LOC:** 45 / 36
- **Difficulty:** 3
- **How it works:** After `carrier.reship` (idempotency key per ticket), the workflow loops: read `shipments.status` in `ctx.run`, return on `delivered`, otherwise `ctx.sleep(10 min)`. A fixed poll count (1,008) stands in for the seven-day deadline, and exhausting it sends the apology.
- **Gaps and workarounds:** Polling again, because the carrier integration cannot call Restate. Per waiting case the cost is one timer, one database query, and one resume every 10 minutes. Each resume of a suspended invocation replays the journal, which grows by two entries per poll to about 2,000 at the end, so total replay work grows quadratically with the wait. That is acceptable at this scale. For longer waits or tighter intervals the S2 pattern (a self-rescheduling object that resolves one promise) keeps the workflow journal constant at the cost of about 30 more lines. Latency is up to one poll interval.

## S4. Shared child work and deduplicated effects

- **LOC:** 86 / 72
- **Difficulty:** 2
- **How it works:** `FraudReview` is a virtual object keyed by customer_id. Its exclusive `review` handler runs the model call once and stores the verdict, and Restate queues every other ticket's call to that key behind it, so they read the stored verdict. Tickets register in the object and `release` clears the verdict when the last open ticket finishes. `OrderRefunds`, keyed by order_id, records refunded amounts and refunds a given amount only once.
- **Gaps and workarounds:** No real gaps. Single-writer keyed objects are exactly this problem. Two notes. The fraud object is locked for the duration of the model call, which is the point here but would hurt if the object had other busy handlers. A lighter alternative for the refund dedupe is an invocation idempotency key (`idempotency_key=f"{order_id}:{amount}"` on the call), which makes the second caller attach to the first call's result, but that only lasts for the handler's idempotency retention (one day by default). The object's state does not expire. `try/finally` cannot be used for the release because suspension unwinds the coroutine with an internal exception, so release is sent on both exits explicitly.

## S5. An agent loop with tools

- **LOC:** 42 / 34
- **Difficulty:** 1
- **How it works:** A `Conversation` virtual object keyed by conversation id handles each message. History lives in K/V state. Each model turn and tool call is a named `ctx.run`, so after a crash completed turns replay from the journal. The reply email is one more `ctx.run`.
- **Gaps and workarounds:** None. The object's queue serializes messages of one conversation. Duplicate event delivery is handled by the producer sending each message with the message id as the Restate idempotency key (or by a Kafka subscription, which dedupes by offset). This SDK version also ships agent integrations (`restate.agents`, OpenAI Agents, Pydantic AI, ADK) that were not needed with the stubbed model.

## S6. Paginated accumulation

- **LOC:** 39 / 32
- **Difficulty:** 1
- **How it works:** A workflow keyed `customer_id:YYYY-MM` runs one `ctx.run` per page. The journaled value is the page's per-currency subtotal and next cursor, not the invoices, so the journal stays small. On restart the 149 completed pages replay from the journal without calling the API.
- **Gaps and workarounds:** None. 200 journal entries are well within limits. Journaling raw pages would also work but would copy every invoice into Restate's log.

## S7. Saga across three bookings

- **LOC:** 54 / 47
- **Difficulty:** 2
- **How it works:** Plain code: after each booking succeeds, push its cancel onto a list. On `TerminalError`, run the cancels in reverse (each in its own `ctx.run` with its own idempotency key), email the traveller and re-raise. Transient errors are retried by `ctx.run` and never reach the handler. Cancelling the invocation also raises `TerminalError` at the next await, so an operator cancel compensates the same way.
- **Gaps and workarounds:** No saga primitive. The pattern is a documented idiom, and it is short. The compensation is registered after the booking because a refusal means nothing was booked and transient failures retry forever. If `max_attempts` were set on the booking, a timed-out booking might have succeeded, and the compensation would need registering first, with the cancel re-looking up the reference through the idempotent booking call.

## S8. The code changes while 1,000 cases wait

- **LOC:** 63 / 43. It reuses S1's loading, approval, refund and mail helpers, and restates the main handler.
- **Difficulty:** 3
- **How it works:** `s8_rollout.py` is a new deployment of `RefundWorkflow` whose main handler applies the gold rule, plus a shared handler only it has, `apply_tier_rule`. New tickets go to the newest deployment and take the rule. The 1,000 waiting invocations stay pinned to the deployment they started on. They decided the old limit before suspending, so the rule reaches them only through a new invocation, which Restate routes to the newest deployment. `poke_waiting_cases` lists the reviewers' inbox and calls `apply_tier_rule` once per case over the ingress. The handler loads the tier and the limit and, when the refund is now under the limit, resolves the case's `approval` promise with `True`. The old code then wakes from its `select`, withdraws the inbox item and refunds. A case still over the limit is not touched, so its promise, any answer and its timer stay.
- **What the operator runs:** serve the new code at a new URL, `restate deployments register http://refunds-v2:9080`, run `poke_waiting_cases()` once, and keep the old deployment up until its invocations drain (four hours at most here), then `restate deployments remove <id>`.
- **Gaps and workarounds:**
  - The rule runs in a side handler, not in the waiting code. The amount comes from the inbox item because version 1 keeps no state a handler can read, and the case reports an approval no person gave.
  - The poke script lives outside the framework, and nothing previews what it will do.
  - Moving the waiting invocations themselves onto the new code (`restate invocations pause` and `resume --deployment`) replays their journal against it, which is safe only if the new code issues the same journal entries in the same order up to the wait. The new rule adds a `ctx.run` before the wait, so it is not used here.
- **Sources:** [Versioning](https://docs.restate.dev/operate/versioning) for immutable deployments, routing of new invocations, draining and pause and resume. [External events](https://docs.restate.dev/develop/python/external-events.md) for resolving a workflow promise from a shared handler. [HTTP invocation](https://docs.restate.dev/invoke/http.md) for the `/restate/call/<Workflow>/<id>/<handler>` URLs. `WorkflowSharedContext` inherits `run_typed` from `Context` in the SDK source ([`restate/context.py`](https://github.com/restatedev/sdk-python/blob/main/python/restate/context.py)).

## Strengths

1. **Virtual objects.** Keyed, single-writer state with a per-key queue turned S4's shared review and refund dedupe, and S5's per-conversation serialization, into a few lines each, with no locks or extra tables.
2. **Durable promises raced against durable timers.** `restate.select(decision=..., timeout=ctx.sleep(...))` made the four-hour approval in S1 about ten lines, and the same futures can be re-raced in a loop, which S2 relies on.
3. **Journaled steps with cheap replay and self-scheduling.** `ctx.run` results replay without re-execution (S5, S6), no determinism rules beyond "same steps in the same order", and delayed sends give a cron-like poller with constant journal size (S2) without any external scheduler.

## Pains

1. **No way to react to data.** S2 and S3 had to poll, because nothing outside Restate can be watched. S2 needed a separate watcher object, a numbered-promise protocol because promises are one-shot, and a bounded post-refund horizon. It is the longest file by far. The low-latency alternative is a CDC pipeline the user has to run.
2. **Versioning is operational, not in code.** Immutable deployments are safe by default, but old deployments must stay up until their invocations drain, and changing the behaviour of waiting invocations means either an external script poking their promises or a hand-written replay-compatible change. There is no patch marker API.
3. **Python SDK rough edges.** `ctx.run` is deprecated in favour of `run_typed`, whose positional-only `options` forces `RunOptions()` before positional arguments (S5, S7). Dataclass support needs an extra install. State reads need manual `type_hint=` and come back as plain dicts and lists. `try/finally` around awaits is unsafe because suspension raises through user code (S4).

## Reactive scenarios with Kafka ingress (S2c, S3c)

Written for `REACTIVITY.md`. Import-checked, and the service set builds. Not run against a server or Kafka, so every statement about behavior is reasoned from the code and the documentation.

- **The route.** A Kafka subscription invokes a handler per record. For a Virtual Object the record key is the object key, and events arrive "in the order in which they arrived on the topic partition" (https://docs.restate.dev/services/invocation/kafka). The page states no exactly-once guarantee. In front of it sit logical replication, Debezium and a topic per table.
- **S2c** (`s2c_chargeback_kafka.py`, 168 lines). A feed object per order holds the latest flag and the watching tickets, and forwards each change to the per-ticket watch object of S2, whose polling handler is gone. Longer than the polling S2 (155) by the feed object.
- **S3c** (`s3c_delivery_kafka.py`, 31 lines). A feed object per tracking number resolves the awakeables of waiting workflows. Its handlers run one at a time per key (https://docs.restate.dev/foundations/services), so a delivery cannot fall between a check and a registration.
- **S9 and S10** were not written. Their shape is the feed object with a reconcile handler.

## S11. Dunning: a schedule that a payment cancels

- **Lines:** 59.
- **How it works:** Kafka subscriptions on the Debezium topics of `invoices` and `invoice_payments` invoke two feed services. An invoice insert sends to the `Dunning` workflow's `run`, keyed by invoice_id. A payment insert sends to its shared `mark_paid` handler, which resolves the durable promise `paid`. The workflow races each deadline against the promise with `restate.select`, sleeping a delta computed from `ctx.time()`, because `ctx.sleep` takes a duration and there is no sleep-until. After suspending it awaits the promise and reinstates by hand.
- **Checked against the documentation:** `ctx.sleep(delta)`, `ctx.time()` (the SDK source: `time.time()`, durably recorded), `restate.select` with `case ["name", value]`, `ctx.promise(name).value()` and `.resolve()` from a shared handler, `ctx.workflow_send(handler, key=, arg=)`, and `restate subscriptions create kafka://... service://...`. Sources: [durable timers](https://docs.restate.dev/develop/python/durable-timers), [external events](https://docs.restate.dev/develop/python/external-events.md), [service communication](https://docs.restate.dev/develop/python/service-communication.md), [Kafka](https://docs.restate.dev/services/invocation/kafka), [`context.py`](https://github.com/restatedev/sdk-python/blob/main/python/restate/context.py).
- **Gaps and workarounds:**
  - Not covered by the documentation: what `mark_paid` does on a workflow whose run has not started, which happens if the payments topic is consumed before the invoices topic.
  - The Kafka page marks this subscription mechanism as older support and points to a standalone Kafka ingress, which was not reviewed.
  - The policy and the due date are read once. A bounced payment cannot start a second run under the same workflow ID.
- **Verified:** import-checked with `restate-sdk` 1.5.5. Not run against a server.
