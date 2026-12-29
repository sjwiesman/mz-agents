# Pools over a number that already goes down

**Proposal, with a prototype of the dataflow. Nothing is installed.** Let a pool take its supply from a view of what is *left*, such as current stock. The view also says which orders it has already subtracted. The engine then stops holding back exactly those units, in the same cut in which the number drops.

The [prototype](../../research/posted/program.py) patches the text of the installed program. Its [tests](../../research/posted/test_posted.py) need a DDIR server and no Materialize.

## The problem

A pool checks `used + take <= limit`, and a committed allocation stays in `used` forever. The limit therefore has to be the gross supply. Most systems publish the net number instead. It drops when we sell, and our sale counts twice.

| What happens | View | Used today | Available today | Used, proposed | Available, proposed |
| --- | ---: | ---: | ---: | ---: | ---: |
| Start | 10 | 0 | 10 | 0 | 10 |
| A holds 2 | 10 | 2 | 8 | 2 | 8 |
| A pays | 10 | 2 | 8 | 2 | 8 |
| The view records the sale | 8 | 2 | **6** | 0 | 8 |
| Five more arrive | 13 | 2 | **11** | 0 | 13 |
| B wants to buy 12 | | | refused for good | | granted |

The error grows with every sale and never goes away. Nothing reports it, because the number is a valid limit. Both columns come from the test `test_a_sale_and_a_restock`.

## The API

```python
class Stock(BaseModel):
    units: Live

class Sale(BaseModel):
    units: Live


inventory = app.view("app.inventory", "sku", Stock)
sales = app.view("app.posted_sales", "id", Sale)

stock = app.pool("stock", over=inventory, remaining="units", posted=sales)
```

- **`remaining=` names a field that already leaves out sales.** `limit=` stays the gross supply. An author has to say which one a view reports, and today the only hint is a sentence in a docstring.
- **`posted=` is required with `remaining=`.** It has a row for each order and item, whose key is the allocation key, a slash and the pool key, such as `A/drive`. `units` is the total of that order that `remaining` already leaves out. No row means zero.
- **The workflow does not change.** It still calls `ctx.maintain` and then `ctx.commit`, and the policy still yields `stock.take(sku, units)`.

Both views come from the same tables.

```sql
CREATE VIEW app.inventory AS
SELECT sku, sum(units)::bigint AS units FROM (
    SELECT sku, units FROM app.receipts UNION ALL SELECT sku, -units FROM app.sales
) moves GROUP BY sku;

CREATE VIEW app.posted_sales AS
SELECT order_id || '/' || sku AS id, sum(units)::bigint AS units
FROM app.sales GROUP BY order_id, sku;
```

Other channels write to `app.sales` with order IDs of their own. Those lower the stock, and match no allocation.

## The rule

Every allocation holds back what the view has yet to subtract.

```text
used      = sum over allocations of max(0, units - posted)
available = remaining - used
```

This is the equation in [Reconciling purchases with live inventory](2026-12-15-reconciliation.md#one-equation), computed for each order and not for each item. That gives several cases their right answer without a rule of their own.

| Case | Why it works |
| --- | --- |
| An order ships in two parts | `posted` goes from 1 to 2, and `used` follows |
| A report hides a restock behind a sale | The posting says what was sold. The size of the drop is never read |
| Another channel sells | `remaining` drops, `used` stays |
| The sale is in the view before the workflow commits | The commit asks only for what is not posted yet, so it cannot be refused for its own sale |
| A paid order will never ship | Post its units and leave `remaining` alone. They become available |
| A returned item is restocked | `remaining` rises |

**A commit is forgotten once it is posted in full.** Its units leave `used` for good, and later changes to its posting mean nothing. State is one row for each commit still to be posted, and the source may delete old postings. The receipt stays, as it does today.

## Why the engine has to do it

**The two numbers must change together.** The application inputs are one subscription, and the [bridge](../../packages/runtime/src/mz_workflows_runtime/bridge.py) closes each Materialize timestamp as a cut of its own. Two views over the same tables change at the same timestamp, so the ledger never sees one half of a sale. A worker or a callback that releases units cannot promise that.

The prototype also shows what a half does. Ten are in stock, A has bought four, and the two halves of its sale arrive in different cuts. Six are left.

| Arrives first | The next request | What happens |
| --- | --- | --- |
| The lower stock | Wants 5, which fit | Refused for good |
| The posting | Wants 9, which do not fit | Granted, and the pool ends at -3 |

So this is the one thing the application must guarantee. **Both views must come from the same transactions.** Feeds that arrive separately, such as two Kafka topics, need a view that withholds an item until both halves are there. The engine cannot detect a violation.

## Alternatives

| Approach | Works today | What is wrong with it |
| --- | --- | --- |
| Publish gross supply | Yes | Best if the application has it. Many only have the net number |
| Add our own sales back in SQL, as `net + sum(sales)` | Yes | A sale nobody reserved is added back too. With ten in stock and an unreserved sale of four, the pool offers ten and six are there. The view also needs every sale ever made |
| Let the ledger own the stock, with a decision that calls `stock.add` for each receipt | Yes | Every other channel has to ask the ledger. A sale that already happened could be refused |
| [Ask the warehouse](../../README.md#when-the-warehouse-reports-remaining-stock) with `applied_by` | Yes | Needs a provider whose reads show a purchase at once. Overlapping purchases delay the count |
| Guess from the size of the drop | No | [Impossible](../../formal/lean/Reconciliation.lean). Our sale and somebody else's look the same |
| A `release` call for the workflow | No | It creates stock on the word of a worker, and it is never in the same cut as the drop |

`applied_by` and `posted` answer the same question with different evidence. A fresh count covers every purchase that settled before it. A posting names the purchase. Use the first if the only source is an API, and the second if the data is in Materialize.

## What changes

1. **Contract.** `Pool.supply` gets a case with the two views and fields. The worker protocol stays as it is, because a `take` already names the pool.
2. **SDKs.** `remaining` and `posted` in Python, Java and TypeScript.
3. **Compiler.** `rules.py` adds the name of the posting to each take, such as `app.posted_sales.units/A/drive`. The dataflow knows an allocation only by a digest, so it could not build that name. Worker input never supplies it.
4. **Dataflow.** Postings arrive as live fields, which the bridge already sends. `allocations.ddp` computes the net legs and remembers commits that are not fully posted. `ledger.ddp` subtracts the credits. The prototype adds about 40 lines to these two files.
5. **Readiness.** While the posting view is not ready, or has two rows for one key, the limit counts as missing and requests wait. Otherwise a missing posting would read as zero and refuse a commit for good.
6. **Reporting.** `mw.pool_balances` needs no change. `pool_limit` is what the view reports and `used` is what is still owed.

Start with these limits. Each can be lifted later.

- Only one allocation may take from such a pool, as with `applied_by`. Two would make the key of a posting ambiguous.
- Only allocations may take from it, and no decision or provider call.
- It has no price, and no saga can undo the allocation. A local undo and a posting for the same units would [free them twice](2026-12-15-reconciliation.md#when-the-warehouse-supplies-individual-postings).

## Evidence

- **Random histories match a serial model.** 40 histories of 60 steps mix holds, resizes, commits, withdrawals, partial shipments, restocks, voids, other channels, sales that arrive early and postings that disappear. Every verdict and every balance agrees. At the end only commits that still owe units take space.
- **The model notices mistakes.** Six deliberate faults in the dataflow are each caught.
- **Existing behavior is unchanged.** The 144 tests in `test_ledger.py`, `test_calls.py` and `test_mixed.py` pass on the patched program.

**Not shown yet.** The prototype takes postings from an input of its own. It has not run against Materialize, with workers, with several items in one cart, or under load. That two views share a timestamp follows from how the bridge reads them and is not tested here.

Before this is installed, extend the [simulator](../simulation.md) with a warehouse whose stock and postings come from one table, and check physical stock against receipts. Add a fault that splits a sale over two timestamps, to confirm that the check sees it. [Reconciliation.lean](../../formal/lean/Reconciliation.lean) proves the equation for one total. It needs the version for each order, and TLC needs the step that forgets a commit.

```sh
scripts/build_ddir.sh --release
MZ_WORKFLOWS_DDIR_SERVER=vendor/differential-dataflow/target/release/ddir_server uv run pytest -q research/posted
```

## Open questions

1. **Should a posting be final?** The proposal forgets a commit once it is posted. If a source later takes a posting back and still means to ship, those units are free for others. Keeping every commit would handle that, and state would grow with every order.
2. **Can we catch the mistake for `limit=`?** A view that depends on objects in `mw` probably subtracts what the engine did. Registration could look that up in the catalog and refuse. A view that subtracts sales from another system looks like any other.
3. **What are the names?** `remaining` and `posted` say what the view reports. `net` and `settled` are shorter, but `settled` already means that a provider call ended.
