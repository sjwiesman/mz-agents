# Allocations as actions

**Proceed for fixed, positive resource demands with declared input coverage.** An allocation uses the existing action identity, permissions, await, receipt, promotion and withdrawal rules. Materialize chooses the result and accounts for every item in the same transaction proposal. There is no provider call for the allocation. Keep provider budgets separate. Keep finalizing a workflow result independent of committing a resource.

The [workflow fixtures](../../tests/reference/stock_app.py), [SQL](../../tests/reference/local_ready.sql), [ordering adapter](../../tests/reference/local_actions.py) and [tests](../../tests/engine/test_local_actions.py) are research code. They use the installed SDK, worker, WebSocket protocol and graph against a scratch schema. The adapter registers an ordinary action whose provider handlers fail if invoked. A trusted SQL projection implements one typed cart policy. The public decorators below are proposed. No installed API changed.

## What the user writes

An inventory view publishes total supply per SKU. Each order has a stable cart ID and positive integer quantities by SKU. The driver includes separate payment status. Changing payment status leaves the allocation target identical.

```python
inventory = app.view("app.inventory", key="sku", model=Inventory)
stock = app.capacity(over=inventory, limit="supply")


@app.allocation(key=lambda cart: cart.id)
def checkout(cart: Cart):
    for sku, units in cart.items.items():
        yield stock.consume(sku, units)


@app.workflow(over=orders, maintain=[checkout], commit=[checkout])
async def fulfill(ctx: Ctx, order: Order) -> str:
    try:
        if order.paid:
            await ctx.commit(checkout, order.cart)
            return "committed"

        await ctx.maintain(checkout, order.cart)
        return "held"
    except EffectFailed:
        return "rejected" if order.paid else "backordered"
```

A workflow sees the result at the await. A materialized output lets other workflows see that decision. A successful commit is permanent for its identity. The workflow output itself remains reactive. A withdrawal can remove the output while the committed stock remains consumed.

Use the existing refusal channel. The SDK raises `EffectFailed` when it reads a refusal. Catch it around the relevant action. A typed subclass would be compatible with this contract. Returning a normal receipt with a rejection bit would let a saga continue to the next operation and potentially claim an acquisition. A maintain refusal describes the attempted target. It cannot erase a previous hold. The code should keep declaring the target while it wants automatic reconsideration.

The action key identifies the **cart**. The capacity key identifies the **SKU**. Distinct carts can share a SKU. All changes for a cart succeed or fail together. Two independent awaits in `ctx.all` have separate outcomes. Use a single allocation for all-or-nothing stock and credit.

## Seven questions

| Question | Evidence | Decision |
| --- | --- | --- |
| Will a refused hold recover? | A negative receipt produced a backorder. The request went idle. A restock woke it and the successful receipt invalidated the backorder. A refused commit stayed rejected even after enough stock arrived. | Retry live maintains when the entire replacement fits. Use a new business identity for a new permanent decision. |
| Is replacement atomic? | A cart held four X and two Y. Changing it to seven X failed at supply five. Both prior quantities stayed held. At supply seven the increase and the return of Y took effect together. | Calculate deltas against the confirmed target. Save only a refusal on shortage. |
| Does promotion spend twice? | After the hold reached seven X, supply dropped to two. Committing the exact held cart preserved the original receipt and left availability at −5. | Honor the existing hold. Promotion needs the same owner and target. A changed target must be resized first. |
| Can a release run twice? | Two releases prepared against the same hold resulted in one acceptance and one stale retry. Checkpoint and maintenance retained the exact balance. Removing a committed order released nothing. | Use the same resource conflict key for release, resize and promotion. Derive the inverse from the last successful target. |
| Is contention stable and fair? | Three backorders competed for one unit. Exactly one acquired it. Losers became idle. A waiting request then lost three consecutive rounds to newer requests. | Safe under contention. Proposal order permits starvation. Use explicit ordering for priority-sensitive policies. |
| Can the limit come from an indexed view? | An aggregate over warehouse locations changed at the same native timestamp as a proposed commit. The old success retried. A stale rejection across restock and checkpoint also retried. A driver withdrawal fenced a proposed commit before the next evaluation. | Yes for complete, keyed projections covered by the ordering feed. Missing or ambiguous supply blocks increases. |
| Does this compose? | A mixed `ctx.all` preserved a successful provider result. A loop reacquired a refused item after another workflow released it. A saga stopped on stock refusal, reversed its own acquisition after a later provider refusal and left a borrowed receipt alone. | Use existing action permissions and receipt witnesses. Use sequential awaits when an external effect depends on allocation success. |

## How the engine decides

### One input order

An ordinary snapshot of an external view alone gives no protection against changes between the snapshot and publication. The [input experiment](../../tests/reference/local_inputs.sql) subscribes to one indexed union of submitted tickets, inventory rows and workflow drivers. It takes the initial snapshot on an empty engine with possibly populated application inputs. After that, progress at time T closes times strictly below T. The relay consolidates both signs of an update per key at each closed timestamp. A removal is a tombstone. Identical replacements with no net change need no invalidation.

The relay blindly appends a synthetic revision at the original timestamp, the assignments and the closure marker in one transaction. The revision uses the preceding integer tick as its pin. It sorts before action tickets at equal time. Its reserved ticket prefix excludes it from the feed of submitted work. The same indexed heads, checkpoints and maintenance rules cover these writes. The relay has no admission logic. This requires a complete, uninterrupted subscription and a common time domain.

A local proposal reads the published prefix, action eligibility and deltas together. It guards the current proof, driver and relevant limit keys and writes the resource key. A prior change to a guard discards both alternatives. Changes to shared usage alone enter the signed capacity check. Each write remains a blind append. The experiment uses fixed integral stock in a distinct counter namespace. The cart cannot supply a negative amount or select its own refund.

### One outcome per action

For a SKU with prior confirmed quantity H and requested quantity N, the adjustment is N − H. The [resolver](../../tests/reference/capacity_resolver.sql) tests a positive adjustment against earlier accepted usage plus that adjustment. A nonpositive adjustment needs no limit check. Promotion copies a receipt with no stock writes. This accounting applies to replacing a hold. A separate transfer that spends and credits the same SKU still needs its gross prerequisite as shown in the [capacity study](2026-12-15-capacity.md).

A locally executed action proposes the reservation and its settlement under the same operation ID. A successful ticket publishes resource, operation, receipt and signed adjustments. A shortage publishes resource, operation and refusal with zero adjustment. A stale proposal publishes nothing. A local operation has no open delivery interval. The adapter trusts the registration and reserves its own IDs. A public implementation should validate the permitted write shape and local executor at deployment and proposal construction.

The refusal remains readable while the matching hold is wanted and infeasible. When it fits again, the ready view emits work. The receipt stays readable until the action resolves. Another refusal replaces the old negative receipt for that owner and target. Success invalidates negative receipts on the previous resource state. This avoids a self-triggering stream of failed attempts. Missing supply has no price or limit at which to make a final decision. Releasing stock still works when the supplying row disappears.

### Contention and fairness

The [contention test](../../tests/engine/test_local_actions.py) separates agreement about the winner from the choice of winner. At one closed timestamp ticket order breaks ties even when insertion order is reversed. At different timestamps a newer request can keep getting its proposal in first. The repeated overtaking trace can be extended indefinitely. Waiting on a resource that never becomes available is a different condition.

The optional [priority projection](../../tests/reference/local_priority.sql) compares positive increases on each shared key by driver epoch, owner and resource. A feasible candidate must have no older feasible competitor on any item it needs. A single total order across items ensures that the oldest feasible candidate can proceed. Disjoint items move in parallel. Reductions and releases bypass this scheduling rule.

In the test, a standing request for three X cannot fit, two younger requests each need one X, and an unrelated order needs two Y. With one X and two Y available, the older one-unit order and the independent order proceed together. Returning X admits the second one-unit order. Raising supply to four eventually admits the large order.

This view is a scheduling policy. It cannot revoke an earlier proposal already in flight. A driver change resets that driver's age. Demands that fit only intermittently can still starve. Ordered selection can also suppress a later candidate even when several would fit, and its self-join needs a cost study for hot SKUs. **Keep strict priority out of the default promise.** Use [ordered admission](2026-12-15-workflow-admission.md) with a certified prefix where business order must be enforced. Independent allocations can compete in proposal order.

### Composition limits

- **All.** A successful label call remains committed while stock is backordered. The subsequent successful allocation reused the label. A provider that must run only after acceptance belongs after the allocation await.
- **Loops.** Each iteration has its own action identity. A two-item loop first reported one hold, then two. The first item had one operation across that transition. Use one multi-item allocation if partial acquisition would be unsafe.
- **Sagas.** An inverse matches the owned, original commit by operation, target and receipt. It spends the inverse key once. The permanent forward receipt remains a historical fact. Scope reversible saga actions to a unique immutable command and stage. A shared forward receipt cannot guarantee ownership of current inventory after a separate compensation. Keep the [existing saga restrictions](../coordination.md#reverse-compensation).
- **Changed payment target.** Promotion requires an exact held target. If the customer changes a cart and pays in one event, a mismatched commit can wait indefinitely. Require a confirmed resize before payment, or design a separate atomic resize-and-commit rule. Do not silently promote the old quantity.
- **Mixed dependencies.** This fixture covers the complete driver and limit sources for these workflows. It does not establish instantaneous local settlement for arbitrary upstream workflow outputs, helper dependencies, TTLs or external approvals. A proof key alone misses independently changing evidence, as the [freeze experiment](2026-12-14-freezes.md) shows. Before admitting those workflows, cover each relevant source and transitive dependency or keep a separate final authorization check. Preserve the provider delivery gate.

## Checks and implementation boundary

[Lean](../../formal/lean/Capacity.lean) checks the replacement identity and the bound on one transition. [TLC](../../formal/spec/Hold.tla) explored 828 distinct states with two clients, mutable supply, changes in demand, promotion, commit, refusal and withdrawal. It checks accounting, bounds on increases, and eventual departure from a continuously feasible waiting state under weak fairness of the corresponding action. Omitting the wake-up, freeing the old receipt on refusal, double charging promotion and leaking a release all fail the specified checks. This finite model abstracts from SQL execution and exact winner order. It assumes the same valid ownership and identity guards as the action lifecycle.

The controlled interleavings run real workers while the test determines when to submit and close proposals. A separate live run starts with a populated driver and warehouse, uses two workers and the continuous ordering and dispatch subscriptions, and observes backordered, held and committed outputs. The only stock operations were a refusal, a successful hold and a promotion. Their final usage was two units.

Use the repository's test Materialize with the repeat-row flag enabled. Run the files separately so their scratch dataflows do not overlap.

```sh
MZ_REQUIRED=1 uv run pytest -q tests/engine/test_local_actions.py
MZ_REQUIRED=1 uv run pytest -q tests/engine/test_capacity.py
formal/lean/check.sh --research
formal/spec/check.sh --research
```

For an installed version, start with one declarative positive-unit action policy, one typed receipt and explicit guard coverage. Compile the policy to a trusted projection or validate its exact expansion. Only the executor derives negative deltas from verified prior receipts. Reject unsupported policies and incomplete evidence at registration. A user-defined Python generator, arbitrary signed credits, general marked-price replacement, and automatic inference of guard coverage are outside this validation. No new journal, Python admission lock, workflow sequence number or user-written recursive SQL is required for the tested cases.
