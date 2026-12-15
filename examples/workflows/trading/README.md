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

The same limit applies to short positions. A sale can close a long position and open a short one. The table shows booked exposure. The ticket also accounts for pending orders. Prices can move a position over its limit after admission. The desk still allows trades that reduce it.

## Follow one order through the system

- [app.py](app.py) defines the shared booking workflow. The ticket supplies an ID, symbol and signed quantity. A blind proposal creates a permanent request key. The first accepted payload wins, including when the same ID is retried.
- [inputs.sql](inputs.sql) selects the oldest undecided request per symbol in Materialize timestamp order, using the proposal ticket to break ties. It joins the price and rules at that snapshot. Each symbol can progress independently. An admission advances the queue immediately, even during review. There is no application journal.
- Materialize checks both exposure changes together. A pending buy reserves its original value and grants no selling credit. Approval books at the frozen price and converts the hold to shares valued at the current mark. Rejection or expiration releases it. The first answer in Materialize order wins. An answer at or after the deadline counts as expiration.
- [outputs.sql](outputs.sql) derives trade history, open lots, realized and unrealized profit, and gross and net exposure. FIFO uses completion order, so a pending order has no cost basis until approved. Monetary amounts are integer cents. The chart shows indicative ticks and may lead the validated price on the ticket briefly.
- [server.py](server.py) accepts orders and votes on loopback. HTTP success only acknowledges submission. Each browser subscribes to the indexed `app.feed` view over a WebSocket. A batch includes all replacements at a closed timestamp. Reloading the page takes a fresh snapshot of the same running simulation.

For a short scripted run, use `uv run python -m examples.workflows.trading.demo`. It uses the same app and input views with a single symbol, a limit of 100, a review threshold of 40 and a five-second review window.
