# Trading desk

This local simulation adapts the [Tyco trading workflow](https://blog.tycoworks.com/p/durable-execution-trading-workflows) to Materialize. You play both trader and reviewer. No broker, credentials or external market data are involved.

Follow [local setup](../../../README.md#try-it-locally) once, then run from the repository root.

```sh
uv run python -m examples.workflows.trading.server
```

Open [127.0.0.1:8088](http://127.0.0.1:8088) after the server prints its address. Use `--port` to change the port and `MZ_URL` to choose your Materialize instance. The server creates a scratch database, books the opening portfolio through the workflow and appends simulated quotes every five seconds. Ctrl+C stops it and drops that database. A new run starts fresh.

## Try two competing orders

1. Select AAPL. Buy 100 shares. The order books automatically if it fits and its value is at most $100,000.
2. Buy 1,000 shares. Near the starting price of $226, this needs review. Watch **Available to buy** fall while the booked share count stays the same.
3. Before the minute expires, buy another 1,000 shares. The second order exceeds the $500,000 long limit including the first hold. Open **Trade history** and select the refused order to see the terms at decision time.
4. Reject the first order. Capacity returns, and the refused order stays refused. A new order needs a new ID.
5. Use **Load review example** to fill in another ticket. Submit it and approve after a price change. Compare the receipt with the live position. Repeat and let the next review expire.

**Order slots left** counts how many more orders this symbol can take. Each symbol has three slots. Opening trades count too. Review holds one slot until the reviewer decides or the order expires. A booking uses the slot for one minute from booking time. A release frees it right away. If the count hits zero, wait for a slot before trying the next review. A refusal on either limit leaves both balances alone.

The exposure resource declares `price="price"` once. Both `consume` and `credit` take a share count. For example, 100 booked shares at $200 use $20,000 of room. When the price reaches $210, Materialize updates that usage to $21,000. A pending order for those same shares would still hold $20,000 until a decision.

The same limit applies to short positions. A sale can close a long position and open a short one. The table shows booked exposure. The ticket also accounts for pending orders. Prices can move a position over its limit after admission. A trade can still reduce exposure if it has an order slot.

## Connect an upstream database

The workflow expects four relations already available in Materialize. Create them from a replicated source or project existing source tables into this shape. Supply money in integer cents and timestamps in Unix milliseconds.

| Relation | Columns | Source contract |
| --- | --- | --- |
| `upstream.orders` | `id text, symbol text, quantity bigint, requested_at bigint` | One immutable, retained row per ID. Positive quantities buy and negative quantities sell. |
| `upstream.instruments` | `symbol text, company text, reference_price bigint, ceiling bigint, threshold bigint, window_ms bigint` | One row per symbol with the exposure limit, review threshold and review duration. |
| `upstream.marks` | `symbol text, at_ms bigint, price bigint` | One positive price per symbol and timestamp. The latest mark drives admission. |
| `upstream.reviews` | `review_id text, vote_id text, reviewer text, approved boolean, authorized boolean` | One immutable row per unique vote ID. The upstream service authenticates the reviewer and checks authority for that admission. |

The order service writes to its source database and owns idempotency. Reusing an ID with different terms violates the contract. Keep the order rows available because the portfolio joins them with the permanent receipts. An order waits for its instrument and first price.

In a database with the `app` schema and these upstream relations, install the [input views](inputs.sql) during installation. The installer creates the decision history before the queue references it. The dashboard projections are optional.

```python
from examples.workflows.trading.app import app
from examples.workflows.trading import schema
from mz_workflows.ddir.bridge import install

install(db, app, setup=schema.inputs)
schema.script(db, "outputs.sql")
```

The runnable demo substitutes [local source tables](simulation.sql) for replication. [desk.sql](desk.sql) supplies its instruments, risk rules and opening orders. The browser ticket appends to `sim.orders`. The review buttons append to `sim.reviews`. The quote generator reads the indexed `sim.quotes` view at startup and appends to `sim.ticks`. These writes only simulate the upstream services. With a real source, omit the simulation scripts and send orders and votes to the upstream services.

## Review an order

Read the frozen request and its review ID from the indexed inbox.

```sql
SELECT review_id, row_key, request, proposed, expires_at_ms
FROM mw.pending_decisions
WHERE workflow = 'book';
```

Use that review ID in the review service. For example, the simulator can accept a vote with a blind insert.

```sql
INSERT INTO sim.reviews (review_id, vote_id, reviewer, approved, authorized)
VALUES ('<review ID>', 'vote-42', 'risk-desk', true, true);
```

The [approval view](inputs.sql) filters out unauthorized votes. Among votes first visible at the same Materialize timestamp, the lowest vote ID wins. `approved = true` books the trade. A false value selects `on_rejected`. The [Python decision](app.py) sets `expires_after` from the instrument's review window. DDIR starts the timer at admission and returns `on_expired` at the deadline, even when the desk is idle. The response must reach Materialize strictly before the deadline.

## Follow one order through the system

- [app.py](app.py) defines the synchronous booking decision. The desk reviews frozen terms, so it omits `Current`. Each order ID drives a single permanent decision. The worker receives a typed row and has no database connection.
- [inputs.sql](inputs.sql) selects the oldest undecided request per symbol by source timestamp, using the order ID to break ties. This orders the rows currently visible in Materialize. A late arrival cannot retroactively displace a previous admission. It joins the price and rules at that snapshot. Each symbol can progress independently. An admission advances the queue immediately, even during review.
- DDIR checks both exposure changes and the order slot together. A pending buy reserves its original value and grants no selling credit. Approval books at the frozen price and converts the hold to shares valued at the current mark. Rejection or expiration releases it.
- [outputs.sql](outputs.sql) derives trade history, open lots, realized and unrealized profit, and gross and net exposure. FIFO uses completion order, so a pending order has no cost basis until approved. Monetary amounts are integer cents. The chart shows indicative ticks and may lead the validated price on the ticket briefly.
- [server.py](server.py) accepts orders and votes on loopback. HTTP success only acknowledges submission. Each browser subscribes to the indexed `app.feed` view over a WebSocket. A batch includes all replacements at a closed timestamp. Reloading the page takes a fresh snapshot of the same running simulation.

For a short scripted run, use `uv run python -m examples.workflows.trading.demo`. It uses the same app and input views with a single symbol, a limit of 100, a review threshold of 40 and a five-second review window.
