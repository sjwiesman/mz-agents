# Durable execution, and reacting to data, compared

The same scenarios written in Temporal, Restate, DBOS, Camunda 8 and mz-agents, and the reactive ones in Inngest, Convex, Pathway and Flink Agents, to compare what each makes easy and what each makes hard. Every implementation uses the shared service stubs in `common/services.py`, so differences come from the framework, not the business logic. Every implementation is in Python except two. Convex functions can only be TypeScript, and Camunda processes are BPMN with Python job workers.

```
comparisons/
  common/services.py       shared domain types and service stubs
  temporal/s1_refund.py ... s8_rollout.py, NOTES.md
  restate/   ...
  dbos/      ...
  mz_agents/ ...
  inngest/   s2c, s3c only
  camunda/   s1 ... s8, s2c, s3c: a .bpmn and a .py each
  convex/    s2c, s3c, s9, s10, in TypeScript
  pathway/   s2c, s3c, s9, s10
  flink_agents/  s2c, s9, s10
  races/                   interleaving tests for Temporal, DBOS, Camunda, Pathway and Flink Agents
  COMPARISON.md            the side-by-side write-up
  REACTIVITY.md            which workloads reacting to data simplifies, and by how much
```

## Rules for every implementation

- Write the code a competent user of that framework would write for production, using the framework's idiomatic features. Do not handicap a framework. Do not add infrastructure the framework does not provide (no hand-rolled schedulers, outbox tables or CDC consumers) unless the scenario cannot be done without it. If you add it, say so in NOTES.md, because that is a finding. S2c, S3c, S9 and S10 lift this rule for change data capture, for every framework, and count what it needs.
- Keep each scenario in its own file. Include the registration and wiring a user would write (worker, service or endpoint setup), once per framework if it is shared.
- Use only the public, documented API of the framework. If unsure of an API, check the framework's documentation or the installed package source.
- Where a scenario needs a capability the framework lacks, implement the closest honest approximation and mark the gap with a short comment naming the missing guarantee.

## The domain

An online store's support system. The functions and data it touches are in `common/services.py`:

- **Postgres tables** owned by other teams: `orders(order_id, customer_id, total_cents, tracking_no)`, `payment_state(order_id, refunded_cents, open_chargeback)`, `shipments(tracking_no, status)` and `refund_policy(auto_limit_cents)`. For Temporal, Restate and DBOS these are reachable through the `db` query functions. For mz-agents they are relations Materialize ingests by CDC, which the workflow binds as views. That ingestion is infrastructure: a Materialize Postgres source needs logical replication, a publication and a replication user on the other team's database (https://materialize.com/docs/sql/create-source/postgres/). S1 to S8 as scored in `COMPARISON.md` give mz-agents that pipeline and forbid the others one. `REACTIVITY.md` counts it for everyone.
- **External services:** `llm.complete` (a model call), `payments.refund` and `payments.reverse_refund` (accept an idempotency key), `mail.send` (not idempotent), `carrier.track`, `invoices.list_page`, `travel.book_flight` / `book_hotel` / `book_car` and their `cancel_*`.
- **A person** approves or declines via an application call. Model this as whatever the framework offers for human input: a signal, an awakeable, a `recv`, or an approval.

## The scenarios

Each scenario states the behavior required. The behavior matters, not the shape of the code.

### S1. Refund with approval (baseline)

A support ticket `(ticket_id, order_id, customer_id, body)` arrives.
1. Load the order and its payment state.
2. Ask the model for a remedy `{kind: refund | reply_only, amount_cents}`.
3. If it is a refund larger than `refund_policy.auto_limit_cents`, ask a person to approve. Wait at most 4 hours. No answer counts as declined.
4. If approved, or under the limit, issue the refund exactly once, with an idempotency key.
5. Email the customer the outcome exactly once.

A crash at any point must not lose progress or repeat the refund.

### S2. React to a chargeback

S1, plus: `payment_state.open_chargeback` can become true at any time. It is written by the payments team's system, which knows nothing about workflows.
- If it becomes true **before** the refund is issued, do not refund. Reply that a chargeback is in progress, and withdraw any pending approval request so the reviewer no longer sees it.
- If it becomes true **after** the refund was issued, reverse the refund with `payments.reverse_refund`.
- If it flips back to false before the refund was issued, carry on as in S1.

The payments system cannot be changed to call the workflow. Say how the change reaches your workflow and with what latency.

### S3. Wait for a data condition

After a reship, wait until `shipments.status` for the tracking number becomes `delivered`, then email a satisfaction survey. If it is not delivered within 7 days, email an apology instead. The shipments table is updated by the carrier integration, which cannot call the workflow. Say how the wait is implemented and what it costs per waiting case.

### S4. Shared child work and deduplicated effects

Tickets are independent workflows, but:
- A refund above $200 needs a fraud review of the customer. All open tickets of one customer must share **one** fraud review, started by whichever ticket needs it first. The others wait on its result.
- Two tickets about the same order that both decide on the same refund amount must produce **one** refund, not two.

### S5. An agent loop with tools

A chat assistant. Each user message for a conversation arrives as an event. For every message, run an agent loop of at most 8 turns: send the history to the model. If the model asks for a tool (`lookup_order`, `track_shipment`), run it and append the result, and repeat. When the model answers, send the reply by email exactly once per user message. After a crash, model calls and tool calls that already completed must not be repeated.

### S6. Paginated accumulation

Build a monthly statement for a customer: page through `invoices.list_page(customer_id, cursor)` until the cursor is null. There may be 200 pages. Sum the totals per currency, then email the statement once. A crash on page 150 must not refetch pages 1 to 149.

### S7. Saga across three bookings

Book a trip: flight, then hotel, then car. If any booking fails permanently, cancel the ones already made, in reverse order, then email the traveller that the trip could not be booked. If all succeed, email the itinerary. Bookings accept an idempotency key.

### S8. Code changes while 1,000 cases wait

S1 is running and 1,000 tickets are waiting on a person's approval. The refund rule changes: the auto-approve limit doubles for customers whose `customers.tier` is `gold` (a new Postgres table other teams own, `customers(customer_id, tier)`).
1. The waiting cases get the new rule. A gold customer's refund that is now under the limit stops waiting for the person, whose request is withdrawn, and is issued exactly once.
2. A case still over the limit keeps waiting on the same request. An answer already given still counts, and the four-hour deadline does not restart.
3. Nothing already decided is decided again: no model call is repeated, and no refund already issued is reversed or repeated.

Deploy the change the way the framework intends. Say what the author writes beyond the changed rule, and what the operator runs.

### S2c and S3c. S2 and S3 with change data capture allowed

S2 and S3 again, with one rule changed: every framework may use its best documented route from another team's table to a workflow, and the infrastructure that route needs is listed for every framework, mz-agents included. The polling implementations of S2 and S3 stay as the answer for a source that offers no change feed.

| Framework | Route | Files |
|---|---|---|
| Temporal | Debezium and Kafka, then a consumer that sends signals | `temporal/cdc_bridge.py`, `s2c_chargeback_signal.py`, `s3c_delivery_signal.py` |
| Restate | Debezium and Kafka, then a Kafka subscription to a Virtual Object | `restate/s2c_chargeback_kafka.py`, `s3c_delivery_kafka.py` |
| DBOS | a trigger on the source table that calls `dbos.send_message` | `dbos/s2c_chargeback_trigger.py`, `s3c_delivery_trigger.py` |
| Inngest | the Neon integration, `cancel=` and `wait_for_event` | `inngest/s2c_chargeback.py`, `s3c_delivery.py` |
| Camunda 8 | Debezium and Kafka, then the Kafka inbound connector correlating messages | `camunda/s2c_chargeback.bpmn`, `s3c_delivery_wait.bpmn` |
| Convex | Debezium and Kafka, then a bridge calling a mutation, with triggers | `convex/cdc_bridge.py`, `convex/convex/*.ts` |
| Pathway | `pw.io.postgres.read` on a replication slot | `pathway/app.py`, `s2c_chargeback.py`, `s3c_delivery.py` |
| Flink Agents | Flink CDC's Postgres connector, converted to messages | `flink_agents/app.py`, `s2c_chargeback.py` |
| mz-agents | a Materialize Postgres source | `mz_agents/s2_chargeback.py`, `s3_delivery_wait.py`, unchanged |

### S9. Fan-out whose membership changes

`recalled_orders(order_id, customer_id)` is written by the quality team. It holds the open orders that contain a recalled product. Rows appear and disappear at any time.
- While an order has a row, its shipment is on hold (`warehouse.hold`), and the customer was told once per recall.
- When the row goes away, the hold is released (`warehouse.release`).
- An order recalled again is held again.

### S10. An entitlement that tracks a policy

`customers.tier` is written by the loyalty team. For one membership year, a customer has the expedited-shipping perk (`perks.grant`, `perks.revoke`) exactly while the tier is `gold`. The tier can change any number of times.

## The interleavings

`REACTIVITY.md` places one change at each point of a case's life for S2c, S3c, S9 and S10 and records what each implementation does. The tests behind it:

| Framework | Tests | How to run |
|---|---|---|
| mz-agents | `tests/examples/test_reactivity*.py`, one Simulation per file | `uv run pytest tests/examples/test_reactivity.py` and likewise for `_windows` and `_membership`, with a local Materialize |
| Temporal | `races/test_temporal.py` | `uv run --with temporalio --with pytest pytest comparisons/races/test_temporal.py` |
| DBOS | `races/test_dbos.py` | the same with `--with dbos`, and Postgres at `DBOS_TEST_URL` |
| Camunda 8 | `races/test_camunda.py`, also S1 to S8 | a `camunda/camunda:8.10.11` container as its docstring shows, then `uv run --with camunda-orchestration-sdk==10.2.2 --with pytest pytest comparisons/races/test_camunda.py` |
| Convex | `convex/races.test.ts`, on convex-test | `npm ci && npx vitest run` in `comparisons/convex` |
| Pathway | `races/test_pathway.py` | `uv run --with pathway --with pytest pytest comparisons/races/test_pathway.py` |
| Flink Agents | `races/test_flink_agents.py` | `uv run --no-project --python 3.12 --with flink-agents==0.4.0 --with apache-flink==2.2.0 --with pytest pytest comparisons/races/test_flink_agents.py` |
| Restate, Inngest | none | import-checked, reasoned from the documentation |

## NOTES.md, per framework

For each scenario:
- **Lines of code**, excluding imports and blank lines.
- **Difficulty**, 1 (trivial) to 5 (needed infrastructure the framework does not provide).
- **How it works**, in two or three sentences.
- **Gaps and workarounds**, especially for S2, S3 and S4.
- **What a code change mid-flight costs.** S8 makes this a scenario of its own.

End with the framework's three biggest strengths and three biggest pains, based only on these scenarios.
