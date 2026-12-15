# Reconciling purchases with live inventory

**Keep the existing admission rule. Normalize each capacity input in an indexed view.** The engine can decide a purchase once and remember its receipt while the warehouse takes over accounting for the units. The [experiments](../../tests/engine/test_reconciliation.py) use the working tree's fixed-unit allocation engine unchanged. They exercise two source contracts. Neither requires a workflow journal, a checkout callback, a worker lock or a new action.

For a provider that applies each purchase synchronously and exposes fresh remaining quantities, use the [installed sampling path](2026-12-15-stock-only.md). The projections below cover systems that instead publish reports or warehouse postings.

## The missing information

Suppose we sold two of ten units and then observed stock of eight. If the warehouse posted our sale, eight are available. If another channel sold two and our order is still pending, six are available. Both histories have the same local receipt and stock observations. A timer, the size of the stock change and a newer Materialize timestamp cannot distinguish them.

Attribution can be as small as one trusted counter per SKU. When the source cannot produce that counter, use identified postings. If it provides only a changing number, **do not use it as an exact reconciled limit**. Obtain a dedicated pool, a supply view excluding our own debits, or a reservation from the authority. External writers can still sell stock before their data reaches us. The engine orders the inputs it has seen. A hard cross-channel guarantee requires a shared admission authority or a separately assigned inventory pool.

This distinction depends on the field. [Shopify's inventory states](https://shopify.dev/docs/apps/build/inventory-management-apps) put a commitment into the available-to-sell calculation at order time. Physical stock can change later. [Adobe Commerce](https://experienceleague.adobe.com/en/docs/commerce-admin/inventory/basics/order-status) describes incremental conversion of reservations on partial shipment. Reconcile at the transition that actually affects the chosen field. Counting the same item at order time and shipment would credit it twice.

## One equation

For a single capacity partition, let N be the authoritative net balance, H active local holds, C cumulative committed units, and R cumulative units of those commits already deducted in N or irrevocably cancelled without delivery. One unit can enter R only once. The experiments keep local compensation separate.

```text
outstanding = H + (C - R)
available   = N - outstanding
            = (N + R) - (H + C)
```

The existing resolver already maintains H + C as a signed total and checks every positive increase against its input. Supply N + R to that same check. The normalized limit can legitimately exceed physical stock. It is an accounting value. Display N and outstanding separately to operators. The installed `capacity_usage.used` still reports the internal counter, including historical purchases.

| Event | Net N | Covered R | Resolver limit | Internal usage | Outstanding | Available |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Opening | 10 | 0 | 10 | 0 | 0 | 10 |
| Hold two | 10 | 0 | 10 | 2 | 2 | 8 |
| Promote to purchase | 10 | 0 | 10 | 2 | 2 | 8 |
| Warehouse ships one | 9 | 1 | 10 | 2 | 1 | 8 |
| Warehouse ships the other | 8 | 2 | 10 | 2 | 0 | 8 |
| One returned item restocked | 9 | 2 | 11 | 2 | 0 | 9 |

A restocked return increases N. Leave R alone. If the warehouse instead irrevocably cancels one unshipped unit, increase R by one and leave N alone. A request to cancel is insufficient. The item might still ship. A purely financial refund says nothing about restocking.

For multi-resource checkout the purchase is atomic, but the warehouse can post one SKU before another and the bank can post independently. Use one calculation per capacity and partition. If the bank provides a gross credit limit, keep that limit unchanged. If it provides remaining credit, apply the same reasoning to the relevant debits. No new global ordering across sources follows from this calculation.

## Prefer a complete balance per key

The smallest integration uses the same keyed SDK view as [checkout](../../examples/workflows/checkout/app.py). When one authoritative current row contains both fields, the application projection is small.

```sql
CREATE VIEW app.inventory AS
SELECT sku, net_units::numeric + covered_units AS units
FROM app.warehouse_balances
WHERE net_units >= 0 AND covered_units >= 0;

CREATE INDEX inventory_key ON app.inventory (sku);
```

```python
inventory = app.view("app.inventory", "sku", Inventory)
stock = app.capacity(over=inventory, limit="units")
```

The counter starts at the same origin as this deployment's admitted purchases. It must be cumulative, deduplicated and specific to the same units, pool and set of irreversible purchases. Earlier sales belong in opening net inventory. A total across all sales channels or a rolling window is unsafe. The source must enforce these properties. Bounds alone cannot establish attribution.

The [split-report projection](../../tests/reference/reconciled_stock.sql) accepts independently arriving halves with the same certified source revision. Only the latest revision observed on **either** feed is eligible. A missing or contradictory half withdraws that SKU's limit. Using the last complete pair can oversell. Using net alone can permanently reject a purchase that actually fits. Using coverage alone can admit one that does not. Require a complete pair for each revision, including unchanged values, or publish a single row.

An atomic update that moves two units between systems leaves the normalized limit unchanged. The ordering subscription has no changed limit to relay. An outstanding quote can still be valid. For split updates the subscription records the gap. The existing guard rejects a prepared proposal across that gap, even after a checkpoint. A matching revision can then wake the owner. Another SKU stays available. [Materialize's explanation of transaction boundaries](https://materialize.com/blog/operational-consistency/) describes why atomic upstream updates can help. Separate feeds need their own evidence of coverage.

## When the warehouse supplies individual postings

The [second projection](../../tests/reference/stock_movements.sql) uses one immutable movement for both quantity and attribution. It calculates N from the opening stock and all physical changes. It calculates R from shipments and definitive voids matched to a successful purchase or promotion by action, permanent cart key and SKU. It excludes holds and refusals. Identical copies count once. Unknown purchases, excessive quantities, gaps and conflicting records withhold the affected limit. A later correction needs authoritative source semantics. This experiment assumes immutable postings.

The projection reads the retained receipt even after the workflow output disappears. Joining a transient workflow output would lose coverage when a driver left. For a reusable integration expose successful allocation legs through a small indexed view with action, business key, capacity, partition, units and internal purchase version. The research fixture reads internal SQL directly and installs after the receipt views. It is not a drop-in predeployment view. A reusable adapter would need to split installation at that dependency.

The source must distinguish ordinary movements from postings for this deployment and provide a stable identity for each. An unrelated sale is a negative physical movement with no credit. Independent posting IDs for the same economic event can defeat deduplication. Business keys must never be recycled. The test restricts matches to one irreversible workflow. It does not validate arbitrary attribution by other writers.

**Keep a single authority for releasing each unit.** Before external submission, ordinary hold withdrawal is fine. A committed purchase may still ship after its driver disappears. Once it can ship, the warehouse must decide shipment or final void. Combining a local saga inverse with warehouse coverage for the same unit creates extra availability. For a future SDK adapter, reject automatic local inverses for externally reconciled legs by default. A saga can ask the provider to cancel and wait for authoritative evidence. The existing automatic inverse remains appropriate for purely local inventory. The experiments do not change saga behavior.

## Garbage collection

| State | Safe retirement |
| --- | --- |
| Resolver proposals | The existing checkpoint saves one usage counter per partition and the current version. Maintenance can remove covered tickets. |
| Complete source snapshots | Retain the newest source revision and its values. An older revision cannot contribute again. An incomplete latest revision must still fence older rows. |
| Warehouse movement details | Retain unresolved legs and deduplication evidence. After an authoritative closed prefix, save its totals and boundaries before retiring its physical rows. |
| Permanent purchase identity | Retain enough to recognize replay and return the original answer. The engine currently retains the confirmed operation and settlement. Removing warehouse rows does not delete these. |

The posting experiment uses contiguous immutable **warehouse** positions per SKU. These are upstream evidence, never workflow arguments. A single maintainer reads an indexed candidate containing the physical balance, cumulative coverage, last warehouse position and closed engine timestamp together. The candidate exists only for a complete, valid prefix with no outstanding committed purchase for that SKU. The maintainer blindly appends this image. Maintenance then retracts superseded rows from indexed full-row projections. Old deliveries under the same position fall behind the cut. A new posting against an archived purchase cannot collect a second credit. Purchases admitted after the sampled engine cut remain eligible for matching.

This simple rule can retain a long tail indefinitely on a busy SKU. A continuously open purchase stops the cut. If that matters, prefer the trusted cumulative balance or extend the checkpoint to carry sparse outstanding amounts per still-open purchase together with an upstream closure guarantee. A maximum observed offset alone cannot prove completeness across gaps. Without a closure guarantee or stable deduplication state, arbitrary late duplicates cannot be forgotten safely. [Adobe's reservation cleanup](https://experienceleague.adobe.com/en/docs/commerce-admin/inventory/basics/selection-reservations) also distinguishes balancing a reservation from deleting its history.

The receipt problem is independent. Purchases A and B of equal size leave the same counter. A future request for A needs a different response depending on which was purchased. No TTL can solve that under indefinite replay. To bound permanent keys, introduce a business contract that closes a namespace of orders, fences older proposals and disallows future reads and retries of those keys, or delegate lookup to an authoritative retained order table. This experiment keeps today's permanent receipt guarantee. It makes no constant-memory claim for the engine.

## Validation and recommendation

The [Materialize tests](../../tests/engine/test_reconciliation.py) run real worker frames against the shared resolver, native ordering feed, checkpoints and maintenance. They cover partial and duplicate shipment, promotion, withdrawal, return, external loss, incomplete reports in both orders, independent SKUs, stale quotes, final voids, order replay and source cleanup. [Lean](../../formal/lean/Reconciliation.lean) checks the arithmetic, the ambiguity of a bare stock drop, the effect of double credit, preservation of the sum under compaction and the information needed for replay. It assumes truthful input and does not prove SQL refinement.

```sh
MZ_REQUIRED=1 uv run pytest -q tests/engine/test_reconciliation.py
formal/lean/check.sh
```

Start with the balance projection. Keep `ctx.commit`, `ctx.maintain` and `app.capacity` unchanged. If multiple applications need posting-level validation, add the indexed receipt projection and an optional SQL adapter per capacity. Keep source-specific reconciliation separate from the resolver. A generic release call would let a workflow create availability without proof that anyone took responsibility for the units.
