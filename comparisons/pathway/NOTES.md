# Pathway (Python)

Written against `pathway` 0.33.1 on Python 3.13, for the reactive scenarios of `REACTIVITY.md` only (S2c, S3c, S9, S10). Pathway is an incremental dataflow engine with a Rust core, built on differential-dataflow ideas. A table is a changelog of insertions and retractions, every derived table is maintained under both, and an output connector receives both. That makes it the closest neighbour of Materialize in this comparison. The question for it is what happens after the view: who calls the services, and who undoes them.

Lines are counted as in `REACTIVITY.md`: no imports, blank lines, comments or docstrings. Files were formatted with `ruff format` at the repository's 120 columns, which splits long expressions over several lines.

## The route

`pw.io.postgres.read(mode="streaming")` reads a table by logical replication. It creates a temporary replication slot with `pgoutput`, snapshots the table and then follows the WAL, delivering an insertion, update or deletion per primary key. It needs `wal_level = logical` and a publication on the other team's database, and nothing in between. It needs a Scale or Enterprise licence key: "This module is available when using one of the following licenses only" (https://pathway.com/developers/api-docs/pathway-io/postgres). Pathway issues the Scale key free of charge (https://pathway.com/pricing). The route without a key is Debezium and Kafka into `pw.io.debezium.read`.

Because the slot is temporary, a restarted program reads a fresh snapshot. Changes made while it was down arrive as the difference between the persisted state and the snapshot, not one by one. This was read from the connector's documentation and not run.

| | On the other team's database | Between the database and the workflows | Code the user owns for routing |
|---|---|---|---|
| Pathway | Logical replication, a publication, a replication user | Nothing: the Pathway process holds the replication connection. Needs a free Scale licence key, or Debezium and Kafka without one | None for routing: a `pw.io.postgres.read` per table (`app.py`). An effect ledger the user writes: 54 lines and a SQLite file (`app.py`, `Ledger`, `maintain`, `once`) |

`app.py` is 140 lines: 86 of schemas, sources and the run call, and the 54-line action layer described next. `main.py` (19) is the entry point that wires all four scenarios into one program.

## What Pathway gives the action layer, and what it does not

Checked in the installed source and by running small programs.

- **Retractions reach Python.** `pw.io.subscribe(table, on_change)` and `pw.io.python.write(table, observer)` call `on_change(key, row, time, is_addition)` for every insertion and every retraction (https://pathway.com/developers/user-guide/connect/connectors/python-output-connectors). A row that leaves a filtered table is a call with `is_addition=False`. This is the hook for undo.
- **An update is two calls, in any order.** "For entries with the same processing time (the same batch) the method can be called in any order" (https://pathway.com/developers/api-docs/pathway-io/python). A subscriber that undoes on retraction and acts on insertion can therefore see the new row before the old one.
- **Changes inside one batch cancel.** An insertion and a deletion of the same row in one commit never reach the subscriber. Run.
- **Async subscribers are serialized.** Each call is awaited before the next, so a slow provider call delays every later output of the program, and a retraction is never delivered while the insertion's call is in flight. Run: four calls of 0.5 s each completed one after another.
- **Failures are the user's.** An exception escaping a synchronous subscriber panics a worker and `pw.run` raises. An exception escaping an async subscriber is dropped with no log line. Both run in 0.33.1. UDFs have retry strategies (`pw.udfs.ExponentialBackoffRetryStrategy`). Subscribers have none.
- **Delivery is at least once.** Persistence restores operator state and input offsets, and a restarted program does not re-emit what subscribers saw before. "The guarantee, given by the framework's persistent recovery, is at-least-once delivery", and outputs of the batch in flight at a crash "may duplicate" (https://pathway.com/developers/user-guide/deployment/persistence). Run with the CSV connector: no re-emission on restart, and a retraction of a pre-restart row reached the subscriber after it.
- **No record of effects.** Nothing tells a subscriber whether the insertion it is now seeing retracted was acted on, under which key, or whether a replayed insertion was already done. Pathway has no settle window on the wall clock, no notion of a committed effect, no undo declaration, no effect identity across cases, and no operator view of failed or unknown calls.

So the action layer is written by the user. `Ledger` is a SQLite table of (effect name, issue, state, row). `maintain(table, do, undo)` acts on insertion and undoes on retraction, writes the issue before the call so a replayed batch repeats the idempotency key, gives each period of an effect the next issue, and ignores a retraction of a row other than the one acted on, which is the old half of an update. `once(table, do)` acts once per name and ignores retractions. Both catch every exception and retry a few times. This is the infrastructure finding: 54 lines, a store, and the semantics of `ctx.maintain`, `ctx.commit` and `undo=` re-derived by hand.

## Time

"Now" is data. `pw.temporal.utc_now(refresh_rate)` is a Python connector that appends the wall clock every `refresh_rate`, 60 seconds by default (https://pathway.com/developers/api-docs/temporal). A deadline is a cross join with its maximum and a comparison, so it fires within one refresh of its time. Run: a row whose comparison does not flip does not churn when the clock ticks. Each tick changes the joined row of every open case, so the work per tick grows with the open cases (reasoned from the join, not measured), and cases are never dropped unless the author adds `forget`. The windowing operators (`windowby`, `forget`, `buffer`, `ignore_late`, temporal behaviours) advance on event time, the maximum of a column seen so far, and do not fire with no new data, so none of them is a timeout by itself.

Two operators stand in for "a decision that must not be revised", class H:

- `asof_now_join` joins each row of an append-only left table with the right table as it is at that row's arrival, and "will not be updated if `other` changes in the future" (https://pathway.com/developers/api-docs/temporal). S2c reads the order and payment for the model this way.
- A UDF that is not `deterministic` has its result memoized "until the row deletion" (https://pathway.com/developers/api-docs/udfs), and `DiskCache` keeps it across restarts. `DiskCache` raises "no persistent storage configured" without persistence. Run.
- `Table.deduplicate` with an acceptor that refuses every new value keeps the first value per instance and ignores retractions of its input. S3c fixes the follow-up mail with it. Run.

## S2c. A refund that follows a live decision

- **LOC:** 93 (`s2c_chargeback.py`), plus the action layer. There is no S1 to reuse, so this holds the model call, the approval, its deadline and the mail texts.
- **Difficulty:** 3
- **How it works:** A ticket's order and payment are read at arrival with `asof_now_join`, and the model is an async UDF whose answer is memoized and cached on disk. A live chain of joins with `payment_state`, `approvals`, `refund_policy` and the clock computes one `outcome` per ticket: `reply_only`, `declined`, `chargeback`, `refund` or `pending`. Three outputs follow it. `maintain` on the `refund` rows refunds on insertion and reverses on retraction. The `pending` rows are written to the reviewers' queue with `pw.io.postgres.write(..., output_table_type="snapshot")`, which deletes a row when it is retracted, so a pending request leaves the queue when a chargeback opens and returns when it clears, with no code. `once` mails the other outcomes.
- **Concepts, 8:** a live join chain as the decision. `asof_now_join` for the read that must not move. A memoized, disk-cached async UDF for the model. A clock table for the four-hour deadline and the 120-day window. A snapshot output as the reviewers' queue. A subscriber that refunds on insertion and reverses on retraction. The ledger. A once-per-name subscriber for mail.
- **Gaps and workarounds:**
  - The model is asked even when a chargeback is already open (I1). A dataflow runs every row through every operator. Gating the UDF on the flag would lose the ticket, because `asof_now_join` reads once.
  - `asof_now_join` drops a ticket whose order has not yet arrived from its own connector. Tickets and orders are separate replication streams, so a ticket written right after its order can, in principle, be processed first. The test waits half a second between them. A left join would instead ask the model with no order.
  - The reviewer's answer is a row in an `approvals` table, written by the reviewers' application and read by CDC. Pathway has no human-input primitive. `pw.io.http.rest_connector` would be the in-process alternative.
  - The refund's result does not flow back into the decision. A subscriber cannot write into the dataflow, so "refunded" and "refund failed" are mailed from the subscriber, not computed by the view.
  - A chargeback that opens after the refund sends the "chargeback" mail as well as the "reversed" one (I5), because the reply subscriber cannot see that the refund subscriber acted.
  - The only window that absorbs a flap is the commit batch: `autocommit_duration_ms`, 1,500 ms by default for the Postgres reader. A flag that opens and clears in two batches reverses and refunds again (I6, I7).
  - Mail is at-least-once across a crash: a mail sent in the batch in flight is sent again on recovery. The ledger narrows this to the gap between the send and the ledger write.

## S3c. Survey on delivery, apology after seven days

- **LOC:** 34
- **Difficulty:** 2
- **How it works:** The reship is an async UDF, memoized and disk-cached, because its result, the tracking number, must flow back into the dataflow. Each case joins `shipments` on the tracking number and the clock. Its outcome is `survey` when the status is `delivered` and `apology` once the clock passes `requested_at + 7 days`. `deduplicate` keeps the first outcome per ticket, and `once` mails it.
- **Concepts, 4:** a join as the wait. A clock table for the deadline. `deduplicate` to fix the first outcome. A UDF as the reship, so its result is a column.
- **Gaps and workarounds:** An effect whose result the dataflow needs has to be a UDF, and Pathway documents UDFs as computations, not effects. Here it works because the call is idempotent by key and memoized. The deadline is late by up to one clock refresh. Without `deduplicate`, a delivery corrected after the survey would later produce an apology too.

## S9. Holds while an order is recalled

- **LOC:** 7
- **Difficulty:** 2, given the action layer. The scenario is a call to `maintain` on the source table.
- **How it works:** `maintain` on `recalled_orders` holds on insertion, mails with the hold, and releases on retraction. A row that returns is a new insertion and gets the next issue, so its hold has a new key.
- **Gaps:** An update of `customer_id` is a retraction and an insertion in either order. Insertion first keeps the hold. Retraction first releases, holds again and mails again.

## S10. A perk while gold, for one membership year

- **LOC:** 16
- **Difficulty:** 2, given the action layer.
- **How it works:** The entitlement is a table: gold customers whose membership year has not ended by the clock. `maintain` grants on insertion and revokes on retraction. A tier change and the end of the year reach the provider the same way.

## Interleavings

All **Run** by `comparisons/races/test_pathway.py`: one Pathway program with all four scenarios in a thread, persistence on, Python connectors in upsert sessions in place of `pw.io.postgres.read`, a clock table the test advances, and recording service stubs. 20 tests, all passing, three runs in a row. The Postgres replication hop itself was not run.

| | Pathway |
|---|---|
| I1. Opens before the decision | Right: no refund, the chargeback mail. The model is asked. **Run** |
| I2. Opens while a person is asked, then clears | Right. The request leaves the queue and returns. The model is not asked again, the deadline does not restart, one refund. Two mails: chargeback, then refunded. **Run** |
| I3. Opens after the decision, before the refund is sent | In the batch that approves: nothing is sent. **Run**. During the model call: refunded, then reversed, because the decision saw the old flag and the subscriber acts before the later batch. **Run** |
| I4. Opens during the provider call | Refunded, then reversed once. The retraction waits for the call. **Run** |
| I5. Opens after the refund | Reversed once. Three mails: refunded, chargeback, reversed. **Run** |
| I6. Opens after the refund and clears at once | In one batch: not reversed. **Run**. In two batches: reversed, then refunded again under the next issue's key. **Run** |
| I7. Open, clear, open after the refund, one batch each | Two refunds, two reversals. **Run** |
| I8. The flag commits around the case's start | Cannot occur as a miss: replication delivers commits in order, and the decision is a join that sees the commit whenever it arrives. Reasoned |
| Approval deadline | Declined at four hours by the clock. An answer stamped after the deadline is ignored. **Run** |
| W1. Delivered before the wait starts | Right. **Run** |
| W2. Delivered during the wait | Right. **Run** |
| W3. Delivery between check and registration | Cannot occur: nothing registers. Reasoned |
| W4. Never delivered | Apology when the clock passes seven days. **Run** |
| W5. Delivered, then corrected after the survey | Survey stands, and no apology follows. Stale, as in the others. **Run** |
| W6. Delivered, then lost, in one batch | No survey. Apology at the deadline. **Run** |
| Delivered after the apology | Nothing more. **Run** |
| F1, F2. Join, leave | One hold each, one release. **Run** |
| F3. Leaves before the hold is sent | In the same batch: nothing. **Run**. In the next batch: hold, release. **Run** |
| F4. Leaves during the hold call | Hold, then release. **Run** |
| F5, F7. Returns, with a row equal to the first | Held again, under a new key. **Run** |
| F6. Deleted and inserted in one batch | The hold stays, nothing is sent. **Run** |
| E1 to E3, E6. Grant, revoke, grant, three periods | Right, five calls with five keys. **Run** |
| E4. Gold, standard, gold in one batch | No call. **Run** |
| E5. Downgraded during the grant call | Granted, then revoked. **Run** |
| End of the membership year | Revoked by the clock. **Run** |

## Verification

| What | How | Status |
|---|---|---|
| S2c, S3c, S9, S10 interleavings | `comparisons/races/test_pathway.py`, 20 tests | Run, all pass |
| Retractions and `is_addition` in subscribers | the tests, and a scratch program | Run |
| Same-batch changes cancel | F3, F6, E4, I6 in the tests | Run |
| Async subscribers are serialized | scratch program, 0.5 s calls | Run |
| Exception in an async subscriber is dropped silently, in a sync one it stops `pw.run` | scratch program | Run |
| Persistence: no re-emission on restart, retraction after restart reaches the subscriber, no licence key needed | scratch program, CSV connector, filesystem backend | Run |
| `DiskCache` needs persistence, non-deterministic UDF memoized across retraction | scratch program | Run |
| `pw.io.postgres.read` streaming, licence key, restart re-snapshot | installed source and documentation | Read, not run |
| Multi-worker sinks, `pathway spawn` | not run | Not verified |
| Crash in the middle of a batch | not run | Not verified |

Run with `uv run --with pathway --with pytest --with pydantic pytest comparisons/races/test_pathway.py`. Lint with `uvx ruff check comparisons/pathway`. Ruff sorts `import pathway` into the first-party block, because `comparisons/pathway` shares the name. Adding `pathway` to `known-third-party` in `pyproject.toml`, beside `dbos`, would fix that.

## Running it

| | Pathway |
|---|---|
| Availability | 4. One process on one machine in the free tier, with threads or processes. A restart recovers from persistence. "High availability with hot failover" and "Horizontal Scalability" are Enterprise features (https://pathway.com/pricing). Several machines need the `multiple-machines` licence entitlement (`pathway/cli.py`). |
| Footprint | one Python process, a persistence directory or bucket, and a replication slot. No server, no Kafka with the licensed Postgres reader |
| Latency per change | the reader's commit interval (1.5 s by default) plus one dataflow pass. Under a second per change in the tests, with a 50 ms commit; not measured. Deadlines are late by up to one clock refresh (60 s by default) |
| Maturity, ecosystem, UI | 0.x releases, many connectors, an LLM xpack for live RAG and model pipelines, a monitoring dashboard. No workflow or effect UI |

## Licence

BSL 1.1 (`LICENSE.txt` in the wheel; https://github.com/pathwaycom/pathway/blob/main/LICENSE.txt). The Additional Use Grant allows free production use on one machine, within the worker limits of the distribution, and not as a Stream Data Processing Service offered to third parties. Each release converts to Apache 2.0 four years after its merge, and no earlier than 20 July 2027. Persistence works with no key. The streaming Postgres reader needs a Scale key, which Pathway issues free of charge. HA and several machines are paid tiers.

## Strengths

1. **Retractions reach the code that acts.** A row that leaves a derived table is a call with `is_addition=False`, so undo needs no watcher, signal or re-read. Every interleaving above ends in the right state, and the races of a separate read and subscription (I8, W3) cannot occur.
2. **The decision is a view, and its side tables maintain themselves.** The reviewers' queue is a snapshot output: a pending request leaves when a chargeback opens and returns when it clears, with no withdrawal code. Deadlines are filters on a clock table.
3. **One process, in Python, with persistence and the model in the dataflow.** Async UDFs with retries, memoization and a disk cache are the documented way to call a model, and the same program reads Postgres by replication with no Kafka.

## Pains

1. **The action layer is the user's.** Pathway knows nothing about what a subscriber did. Which effect is live, under which key, what undoes it, what may be retried, what is sent once: 54 lines and a store here, and the semantics are the author's to get right. A failing async subscriber is dropped silently.
2. **Revision is the default, and freezing takes three mechanisms.** The model call must be read through `asof_now_join` and memoized, and the survey fixed with `deduplicate`, or the program revises them. `asof_now_join` can miss a row from another connector that has not arrived yet, and the model is asked even when the decision cannot use it.
3. **Effects cannot feed decisions.** A subscriber's outcome, such as a refused refund, does not enter the dataflow, so mails about it are written imperatively, and an effect whose result the dataflow needs, the reship, has to be a UDF. The only flap window is the commit batch.

## Verdict: what is Materialize, and what is the action layer

What Pathway shares with mz-agents comes from incremental views, and Pathway has it with no Materialize: a read of another team's row is a subscription, so there is no routing code, no registration race (W3) and no trigger race (I8). A change and its reversal inside one batch cancel (F3, F6, E4). Membership and entitlement are tables (S9, S10 are a few lines). A deadline is a filter against a clock. A request queue is a maintained table, so withdrawal is free. On S3c, S9 and S10 the end states match mz-agents' in every run.

What Pathway lacks is the layer mz-agents puts on top of the views: effects with identity, issues and declared undo; maintained versus committed effects; a settle window on the wall clock rather than the commit batch; failure and `unknown` states an operator sees; steps that are fixed once they return, without choosing among `asof_now_join`, memoized UDFs and `deduplicate`; effect results that feed back into the decision; an imperative body that can branch before calling the model; and rollouts with a preview. In S2c that layer is the difference: Pathway's decision is short, but the reversal, the issue numbering and the once-only mail are hand-written and stored outside the framework. The flap behaviour differs too: Pathway reverses on any retraction that crosses a batch (I6, I7), as Temporal does, where mz-agents absorbs it in the settle window.
