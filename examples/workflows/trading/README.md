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

The capacity declares `price="price"` once. Both `consume` and `credit` take a share count. For example, 100 booked shares at $200 use $20,000 of room. When the price reaches $210, Materialize updates that usage to $21,000. A pending order for those same shares would still hold $20,000 until a decision.

The same limit applies to short positions. A sale can close a long position and open a short one. The table shows booked exposure. The ticket also accounts for pending orders. Prices can move a position over its limit after admission. The desk still allows trades that reduce it.

## Connect an upstream database

The workflow expects three relations already available in Materialize. Create them from a replicated source or project existing source tables into this shape. Supply money in integer cents and timestamps in Unix milliseconds.

| Relation | Columns | Source contract |
| --- | --- | --- |
| `upstream.orders` | `id text, symbol text, quantity bigint, requested_at bigint` | One immutable, retained row per ID. Positive quantities buy and negative quantities sell. |
| `upstream.instruments` | `symbol text, company text, reference_price bigint, ceiling bigint, threshold bigint, window_ms bigint` | One row per symbol with the exposure limit, review threshold and review duration. |
| `upstream.marks` | `symbol text, at_ms bigint, price bigint` | One positive price per symbol and timestamp. The latest mark drives admission. |

The order service writes to its source database and owns idempotency. Reusing an ID with different terms violates the contract. Keep the order rows available because the portfolio joins them with the permanent receipts. An order waits for its instrument and first price.

In a database with the `app` schema and these upstream relations, install the [input views](inputs.sql) during installation. The installer creates the decision history before the queue references it. The dashboard projections are optional.

```python
from examples.workflows.trading.app import app
from examples.workflows.trading import schema
from mz_workflows.runtime.install import install

install(db, app, setup=schema.inputs)
schema.script(db, "outputs.sql")
```

The runnable demo substitutes [local source tables](simulation.sql) for replication. [desk.sql](desk.sql) supplies its instruments, risk rules and opening orders. The browser ticket appends to `sim.orders`. The quote generator reads the indexed `sim.quotes` view at startup and appends to `sim.ticks`. These writes only simulate the upstream services. With a real source, omit the simulation scripts and send orders to the upstream service.

## Follow one order through the system

- [app.py](app.py) defines the shared booking workflow. Each order ID drives a single permanent decision. The worker receives a typed row and has no database connection.
- [inputs.sql](inputs.sql) selects the oldest undecided request per symbol by source timestamp, using the order ID to break ties. This orders the rows currently visible in Materialize. A late arrival cannot retroactively displace a previous admission. It joins the price and rules at that snapshot. Each symbol can progress independently. An admission advances the queue immediately, even during review. There is no application journal.
- Materialize checks both exposure changes together. A pending buy reserves its original value and grants no selling credit. Approval books at the frozen price and converts the hold to shares valued at the current mark. Rejection or expiration releases it. The first answer in Materialize order wins. An answer at or after the deadline counts as expiration.
- [outputs.sql](outputs.sql) derives trade history, open lots, realized and unrealized profit, and gross and net exposure. FIFO uses completion order, so a pending order has no cost basis until approved. Monetary amounts are integer cents. The chart shows indicative ticks and may lead the validated price on the ticket briefly.
- [server.py](server.py) accepts orders and votes on loopback. HTTP success only acknowledges submission. Each browser subscribes to the indexed `app.feed` view over a WebSocket. A batch includes all replacements at a closed timestamp. Reloading the page takes a fresh snapshot of the same running simulation.

For a short scripted run, use `uv run python -m examples.workflows.trading.demo`. It uses the same app and input views with a single symbol, a limit of 100, a review threshold of 40 and a five-second review window.
