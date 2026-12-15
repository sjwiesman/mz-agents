# Can the resolver reconcile a quantity alone?

**A passive feed of current quantities cannot reconcile shared inventory exactly.** The most useful alternative is a fresh quantity read following an existing provider settlement. It requires specific visibility guarantees. The [experiments](../../tests/engine/test_stock_only.py) use Materialize, real worker frames, the native ordering subscription, blind proposals and checkpoint maintenance. The causal read path is installed. The exclusive-pool variant is a research fixture.

## One observable history, two correct outcomes

We start with ten units, commit two locally, prepare an order for seven, checkpoint, observe eight, checkpoint again and submit the old proposal. Both versions of the resolver reject the stale proposal. On retry they have the same quantities, local receipts, relative order and checkpoint boundaries.

| What happened outside the engine | Actual room | Correct decision on seven |
| --- | ---: | --- |
| The warehouse posted our two | 8 | Accept |
| Another channel sold two and our two are still pending | 6 | Refuse |

Keeping the charge yielded six and a refusal. Releasing on the drop yielded eight and acceptance. The latter oversells by one in the second history. Waiting avoids choosing incorrectly, but both feeds can remain at eight indefinitely. Saving every earlier value, guessing FIFO, delaying GC or waiting for subscription progress adds no distinguishing observation.

In this example, quantities up to six fit either history, quantities above eight fit neither, and the middle is uncertain. This bound is relative to observed inventory. Other writers can change stock again before we see it. An unconditional cross-channel guarantee needs the warehouse to enforce its own sale or assign an exclusive pool.

## A restricted stock-only solution

The [SQL variant](../../tests/reference/stock_only.sql) derives an adjustment in the same input ticket as each stock change. It pairs successive ordered reports per SKU, including the last frozen value across a checkpoint.

```text
decrease    = max(previous - current, 0)
outstanding = outstanding - decrease
available   = current - outstanding
```

The resolver processes this signed change together with ordinary acquisitions, hold changes and promotions. The completed transaction history can leave after a checkpoint. The remaining balance falls to zero when every purchase clears and all holds leave. There is no lifetime sales counter or per-order posting table.

This is exact for fungible units only when all decreases discharge previously committed, still charged purchases, reports arrive in order, and restocks never hide decreases within a reported change. The starting snapshot must have no unaccounted prior debits. Do not separately compensate the same purchases. The test exercises two SKUs, an outstanding hold, partial deductions, a distinct restock, replay, compaction and two competing purchases. It also shows the failure of net snapshots. Shipping six while adding four appears as a drop of two. Four units remain incorrectly charged. An unrelated loss could instead release units that are still owed. No observed decrease identifies which individual order shipped.

The variant uses a window over the uncheckpointed tail for a reference calculation. It has no measured performance guarantee. Do not enable this interpretation automatically.

## A fresh quantity read after an applied purchase

This alternative still asks the warehouse for one number per SKU. It uses an additional fact from the existing action path. The successful purchase response must mean the whole debit already affects that number. A fresh read started after the response must include that effect. An order accepted for future fulfillment, a cached observation, or a CDC update that happens to arrive later does not establish this. The local allocation receipt by itself proves only admission.

The [matching view](../../src/mz_workflows/runtime/sql/requests.sql) uses two actions with the same immutable cart key and exact target. The local action commits capacity first. The provider action performs the purchase. The sampling path is the sole publisher of limits for this capacity. See the [SDK and example](../../README.md#when-the-warehouse-reports-remaining-stock).

1. Before the read, fetch the engine's closed timestamp and the quantity of matching definitive provider settlements since the previous accepted read's starting timestamp in one indexed snapshot.
2. Fetch the current stock. The warehouse supplies no order IDs, timestamp, watermark or lifetime totals.
3. Blindly propose the new limit, that starting timestamp and a negative adjustment for just the quantity identified in step 1. The existing resolver accepts all three together. A competing accepted sample changes the same keys and forces the loser to discard its response and start over. An allocation made in the meantime stays charged.
4. Checkpoint the current outstanding balance, quantity and latest accepted read boundary per SKU. Old proposal rows can leave. A later read includes only settlements strictly after that boundary. Equal quantities must still be published when they cover new work.

There is no dedicated coordinator or lock. This requires a causal read of the warehouse and uses ordinary OCC conflicts between samples. It cannot be implemented by assigning a local timestamp to an arbitrary arriving stock message.

The fixture uses an in-memory warehouse behind a WebSocket action. It tests a restock masking a purchase, another channel selling a different item, duplicate reads across maintenance, a purchase during a read, driver withdrawal and replay. The SQL resolver and its checkpoint code are unchanged. The fixture uses one irreversible purchase per cart. A definitive refusal releases the charge with a refreshed quantity. Partial success, cancellation and abandoned submissions need separate authoritative outcomes.

### Overlap and permanent denials

A read can start before a purchase settles and return a number already reflecting that purchase. In the two-worker test a restock restores ten, then a three-unit purchase lands during the read. The response says seven but its starting pin cannot clear those three. A naive calculation would show four and permanently decline an order for seven.

SQL suppresses the limit whenever an unaccounted application could have reached the warehouse by publication. The order for seven waits without a refusal. A second read starts after settlement, returns the same seven and clears the charge. The order then succeeds. Independent keys remain available. A continuous stream of overlapping purchases can delay a clean read.

## What GC can reclaim

The local counter measures outstanding units. It can go up and back to zero. The sample timestamp is a local conflict boundary and never a quantity. Maintenance can remove covered proposals, and the sample view ceases to report covered debits. The test verifies empty proposal history and zero usage after reconciliation. The engine still retains permanent action receipts for replay, including the provider receipt. The matching view also depends on those retained records. No bounded-memory claim applies to arbitrary permanent keys or to the size of the underlying SQL arrangements.

The [Lean checks](../../formal/lean/Reconciliation.lean) cover the decision ambiguity given identical observations, hidden restocks, conservative overlap and disjoint settlement intervals. They assume the source guarantees above. They do not prove the visibility of an external system or the SQL implementation.

## Decision

Keep the passive shared-stock case unsupported for exact reconciliation. Prefer the fresh-read approach if successful purchase already means applied and a read can be causally ordered after it. For asynchronous fulfillment, seek the smallest additional evidence of application, such as a shipment fact or a certified source boundary. The [other projections](2026-12-15-reconciliation.md) cover richer upstream inputs. The SDK binds the two actions through `@app.allocation(applied_by=purchase)`.

```sh
MZ_REQUIRED=1 uv run pytest -q tests/engine/test_stock_only.py
formal/lean/check.sh
```
