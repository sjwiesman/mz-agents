# Durable execution, four ways

The same scenarios written in Temporal, Restate, DBOS and mz-agents, to compare what each makes easy and what each makes hard. Every implementation is in Python and uses the shared service stubs in `common/services.py`, so differences come from the framework, not the business logic.

```
comparisons/
  common/services.py       shared domain types and service stubs
  temporal/s1_refund.py ... s7_trip_saga.py, NOTES.md
  restate/   ...
  dbos/      ...
  mz_agents/ ...
  COMPARISON.md            the side-by-side write-up
```

## Rules for every implementation

- Write the code a competent user of that framework would write for production, using the framework's idiomatic features. Do not handicap a framework. Do not add infrastructure the framework does not provide (no hand-rolled schedulers, outbox tables or CDC consumers) unless the scenario cannot be done without it. If you add it, say so in NOTES.md, because that is a finding.
- Keep each scenario in its own file. Include the registration and wiring a user would write (worker, service or endpoint setup), once per framework if it is shared.
- Use only the public, documented API of the framework. If unsure of an API, check the framework's documentation or the installed package source.
- Where a scenario needs a capability the framework lacks, implement the closest honest approximation and mark the gap with a short comment naming the missing guarantee.

## The domain

An online store's support system. The functions and data it touches are in `common/services.py`:

- **Postgres tables** owned by other teams: `orders(order_id, customer_id, total_cents, tracking_no)`, `payment_state(order_id, refunded_cents, open_chargeback)`, `shipments(tracking_no, status)` and `refund_policy(auto_limit_cents)`. For Temporal, Restate and DBOS these are reachable through the `db` query functions. For mz-agents they are relations Materialize ingests by CDC, which the workflow binds as views.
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

## NOTES.md, per framework

For each scenario:
- **Lines of code**, excluding imports and blank lines.
- **Difficulty**, 1 (trivial) to 5 (needed infrastructure the framework does not provide).
- **How it works**, in two or three sentences.
- **Gaps and workarounds**, especially for S2, S3 and S4.
- **What a code change mid-flight costs.** S8 makes this a scenario of its own.

End with the framework's three biggest strengths and three biggest pains, based only on these scenarios.
