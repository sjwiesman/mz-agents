# Ordered admission from an ordinary workflow

**Approve a bounded implementation.** Drive one ordinary workflow per active symbol, read live capacity explicitly, and seal an ordered set of results by trade ID in one optimistic proposal. Use an indexed page and a Python loop for small, cheap decisions. Keep `ctx.loop` available for expensive incremental transitions. Defer a dedicated fold primitive, an admission decorator, and a general race API.

This extends the [final decision study](2026-12-15-final-decisions.md). The [executable comparison](../../tests/engine/test_booking_fold.py) runs the installed SDK, WebSocket protocol, graph, Materialize resolver and checkpoint path. Publication and dispatch for final decisions are **test adapters**. This document proposes the public contract.

## The important distinction

AAPL can have an infinite succession of batches. T1 can be admitted once. Sealing the AAPL root forever would strand the second batch. Sealing arbitrary leaf results as each returns would let an invalid or incomplete computation consume capacity. The useful operation is to **bind the completed results to exactly the input identities the runtime supplied**. The group is the unit of validation. Each trade is a unit of permanence. The symbol remains a live scheduling key.

For example, the test submits 35 alternating purchases and sales. The first 32 leave the balance exactly unchanged. The symbol is still present, and the next three trades must run. Neither a balance change nor the appearance of a new symbol can signal this transition reliably. An ordered request page and the attempt token both matter.

## Proposed SDK

Keep SQL responsible for the current book and the ordered input. The application supplies eligible requests with stable IDs, partition and immutable acceptance order. A reusable projection gives one indexed row per symbol holding the first bounded page. Use an explicit tie-breaker. Materialize documents the [per-group Top-K pattern](https://materialize.com/docs/transform-data/idiomatic-materialize-sql/top-k/). The page is a value with a bounded ordered collection of rows. There is no new general range query in the worker protocol.

The intended application code uses a pure transition and an ordinary workflow. Only the output registration and finalization call below are proposed.

```python
@app.workflow(over=requests, reads=[limits], final=admissions)
async def admit(ctx: Ctx, page: RequestPage) -> list[Decision]:
    capacity = ctx.rows(limits)[page.symbol]

    results = []
    for trade in page.orders:
        capacity, decision = classify(capacity, trade)
        results.append(decision)

    return ctx.finalize(results)
```

Here `admissions` is a typed output contract registered at deployment. It specifies the authorized source page, its partition and key columns, the result schema, and which resolver-owned inputs and aggregate groups must be validated and advanced. The runtime binds the ith result to the ith input. A worker cannot widen the set of keys. The reference includes IDs in returned values and rejects missing, extraneous, repeated or reordered IDs. A future positional encoding can omit redundant IDs. Reject partial pages, unbounded pages and uncovered dependencies. If a business decision is negative it must still return a result for that trade.

For a single trade workflow the contract can bind one value to the driver ID. The choice of identity comes from the declared output relation, never from whether the value happens to be a Python list. A list can itself be one legitimate result. Use the same `ctx.finalize(value)` for both. Make it a return marker that carries no authority by itself. The first implementation should support only pure, complete final returns. Fail closed on effects, untracked inputs and mixed final and ordinary returns until their contracts are specified.

The comparison used a separate active-symbol driver to test the original design. The direct publication test then used the simpler variant above. **The page itself drives the workflow.** The symbol and trades arrive as the driver payload. Only capacity needs a keyed fetch. This removes one view and one lookup from the proposed deployment. The same explicit capacity read still tracks changing limits. No outstanding requests means no admission work, even when prices change.

## What ran

The [inputs](../../tests/reference/booking_fold.sql) use the bounded, nonrecursive `booking_window` from the [SQL reference](../../tests/reference/booking_batch.sql). The recursive part is an independent oracle. Neither Python implementation reads its decisions.

1. **One page.** Read capacity and one ordered collection using `ctx.rows`. Apply the same pure transition to each element. Return the result vector. The root records the driver and two keyed reads. A change inside the page can rerun the whole page. A later window never includes a finalized request.
2. **Existing incremental loop.** Read capacity, then call `ctx.loop` with the symbol and a bounded state containing the running balances and most recent result. Each position reads an indexed slot containing the trade identity and quantity. A short page witnesses the first missing position. A full page stops at its bound. To exercise reuse without copying a growing list into every boundary, the [reference projection](../../tests/reference/booking_publish.sql) collects one decision per active, completed leaf of the single loop under a valid returned root. Reused leaves contribute. Passive trees, provisional roots and the end sentinel do not. This inspection of private span state is suitable only for the experiment. A general output channel would need explicit emission metadata and occurrence identity for nested or repeated calls.
3. **Direct publication.** For the pure page workflow, take the verified root result and the authorized page, version guards and published prefix in one read-only transaction. Send one blind ticket without installing a provisional graph. The reference restricts the exact driver, functions, read keys and schemas. The installed graph still handles ordinary reactive workflows. The direct route needs a separate dispatch token since it writes no graph nodes.

The first two paths stage a current workflow result and then prepare a group at a fresh pin. The second read checks the root is still current. Preparation includes its proof key. Provisional outputs in this harness are comparison inputs only. A shipping implementation must keep them private. Public readers see the final binding from the winning ticket.

### What the comparison found

On local Materialize v26.47.0, the measured graph work before the final publication ticket was as follows. Each cell gives evaluation proposals, newly recorded nodes and serialized node bytes. Counts exclude the final business proposal, SQL indexes and wire framing.

| Change | Existing loop | One page |
| --- | ---: | ---: |
| Four initial requests | 1 / 9 / 13,492 | 1 / 1 / 774 |
| Append the fifth before publishing | 5 / 5 / 7,065 | 1 / 1 / 850 |
| Cold 32-request window | 1 / 59 / 98,105 | 1 / 1 / 2,647 |
| Next three with unchanged balances | 2 / 6 / 8,724 | 1 / 1 / 730 |

The loop executed **only the fifth trade** on the append. Rebuilding and validating the enclosing ranges still cost five evaluation proposals. For the full window it recorded 34 reads versus three for the page. The next window executed only the remaining three trades. Changing the initial capacity changes the loop seed, which can eliminate reuse. For cheap arithmetic and immutable requests the short bounded recomputation is a good trade. Use the incremental loop where retained subcomputations are valuable. These are fixture observations, with no claim that a particular page size or strategy maximizes throughput.

In both cases the book itself remains incremental. Materialize maintains positions, pending holds, capacity, the outstanding queue and its head. A page result never carries a replacement balance into the next window. The new seed always comes from the current book. This avoids double-counting a prior window and accounts for intervening answers, rule changes and marks.

## Conditions for safe publication

1. **One ordering boundary.** Bind request IDs once and order by original closed timestamp and ticket. Later requests can only extend a previously observed prefix. This is why a page already proposed can win before a later append is evaluated. Sorting by a mutable priority or client timestamp breaks this argument. Such an ordering needs a version guard for the entire selection, including insertions. [Subscription progress](https://materialize.com/docs/sql/subscribe/#progress) closes times strictly before the frontier. Wait for closure before publishing any result.
2. **One consistent pin.** For direct publication, the driver, capacity, authorized IDs, current rules, answer generation and published prefix come from the same strict read-only transaction. The actual resolver pin is the published prefix. The runtime checks the typed result, exact source and key coverage and complete ordered group. It supplies the authorized business keys. A stale or maliciously miskeyed page must never emit a subset. The application remains responsible for trusted deterministic policy code and complete declared coverage of aggregate changes.
3. **One conflict set.** Write every admission key and the symbol version. Read the market/rules version and the relevant proof version. Validate that no earlier answer changed the book, using the [existing answer counter guard](2026-12-15-final-decisions.md#admission-experiments). This also protects denials that could become fits. New bookings, votes, releases, mark changes and rule changes must all participate. A `ctx.rows` witness alone cannot certify a permanent result against an out-of-band change. The reference bounds the answer counter and assumes immutable deployment, no independent venue writes and a single uninterrupted ordering relay.
4. **One atomic blind append.** The [resolver](../../src/mz_workflows/runtime/sql/prefix.sql) decides the complete group as in [McSherry’s transaction model](https://github.com/frankmcsherry/blog/blob/master/posts/2025-04-27.md). A rejected ticket produces no decisions. A winning ticket can contain business refusals which remain final. The next page excludes all finalized trades, including refusals. Preserve original bindings, versions, timestamps and counters through checkpoint and maintenance.
5. **Renew demand after loss and advancement.** The existing dispatch token for evaluation watches graph writes. The direct path has none. The test's indexed `page_dispatch` adds the head trade ID and the latest closed symbol attempt, including losses. A new positive hint causes a fresh indexed read. Duplicate and stale hints are harmless. Under constant price or rule changes retries can starve. Do not promise bounded latency from serial safety.

The live test forces a competing release before a page containing a rejection. Both proposed decisions lose and recomputation books both trades. It also changes the price before a direct proposal, observes a renewed subscription hint for the same head, appends a later request sorting earlier by its text ID, races duplicate proposals, and observes the new head after publication. The original request order wins. A checkpoint followed by replay cannot replace an earlier binding. The time and approval races are covered separately in the [booking tests](../../tests/engine/test_booking.py).

## Primitive decisions

| Candidate | Recommendation |
| --- | --- |
| `ctx.rows` | Keep keyed, pinned reads. An ordinary indexed view can hold a bounded page. Add a reusable Top-K projection helper only after a second example establishes the required options. |
| `ctx.loop`, `ctx.fold` | Keep one incremental executor. Plain Python covers short pages. If a reusable loop needs per-item output, add typed leaf output separate from carried state and project only reachable occurrences of the completed loop. Avoid storing a growing result vector at each boundary. |
| `ctx.step`, `ctx.finalize` | Share the immutable value binding. Keep private step identity and fresh delivery validation. A final return publishes by declared business keys at the resolver cutoff. The [freeze study](2026-12-14-freezes.md) explains why collapsing those validation points changes behavior. Never freeze the symbol's lifetime or infer publication from a bare return. |
| `ctx.first`, `ctx.sleep_until` | Keep the existing timer. For this application, reviewer and timer tickets race for one immutable answer slot. SQL compares the winner's native time with the deadline. For current-state waits a keyed read and timer suffice. A general first-occurrence race requires trustworthy occurrence timestamps, retained evidence and a closed frontier. Two currently true predicates contain too little information. Defer a generic primitive. |
| `ctx.maintain`, `ctx.commit`, `ctx.all` | Keep external effects downstream of permanent decisions. Pending rows already represent holds in this application. A group of awaited effects does not give atomic business publication. |
| Journal | No installation or replay. The resolver still orders intents and retains business facts. A dense application sequence would duplicate the acceptance order here. |

## Implementation plan and exit criteria

1. **Define the boundary.** Specify one and many bindings, exact group authorization, supported inputs and eligibility loss in `formal/MODEL.md`, TLC and Lean before changing installed semantics. Prove permanent identity, no partial group, ordered-prefix equivalence, preservation across compaction and reactivation after loss under stable inputs. Require negative tests for a missing answer guard, an uncovered insert, a stale release, an extra key, a lost retry and an incorrectly sealed owner.
2. **Implement the narrow direct path.** Register a final output contract and add a verified final return marker to the SDK and protocol. Restrict it to complete pure roots over authorized resolver-backed pages and keyed reads. Disallow effects and unverified child evidence. Reuse the existing proposal writer, prefix, checkpoint and subscription machinery. Publish typed indexed final rows separately from current workflow outputs. Regenerate protocol fixtures. Test on the actual listener with multiple workers, cancellation before publication, backlogs and live market churn.
3. **Validate transfer and costs.** Reuse the same contract for inventory allocation with per-SKU holds. Compare ordinary pages, incrementally repaired loops and the SQL oracle at several sizes. Include contention, repeated price invalidation, unrelated symbols, bytes retained, oldest waiting age and time to final decisions. Reject a default that repeatedly starves under the target input rates. Keep SQL available when maintaining the transition itself in Materialize is essential. The Python variant moves bounded classification to a stateless worker.
4. **Generalize only on evidence.** If expensive transitions justify it, expose per-leaf outputs through the existing loop and certify the complete active group. Add a fold convenience wrapper only if it removes repeated application code. A race helper can follow once two applications share an occurrence and deadline policy. Keep the public API small until then.

Run each file separately against a local Materialize. The tests create and drop their own databases.

```sh
MZ_REQUIRED=1 uv run pytest -qs tests/engine/test_booking_fold.py
MZ_REQUIRED=1 uv run pytest -q tests/engine/test_booking.py
```

The installed runtime, SDK and formal semantics are unchanged. The suite controls work dispatch and ordering publication to force races. It uses actual SQL, native timestamps, subscriptions and a real SDK socket. It does not demonstrate general SQL dependency inference, liveness under continuous contention, production performance, runtime recovery or arbitrary graph finalization.
