# From a workflow read to a settled receipt

> Historical experiment. See the [installed engine](2026-12-14-blind-writes.md) for current behavior. The original implementation and results are available at `3ce6b64`.

The [native-order resolver](2026-12-14-native-order.md) can handle a whole action cycle with three kinds of proposal. The key distinction is **who can authorize a send and who can accept its reply**. A current workflow proof authorizes the send. Once authorized, the immutable operation owns the reply, even if the workflow changes its mind.

## Run the experiment

Use local Materialize or set `MZ_URL`. The [demo](../../scripts/cycle_demo.py) creates a scratch database, runs two evaluators and a real SDK worker over WebSockets, and drops the database. The provider is a local Python action. No credentials are needed.

```sh
uv run python -m scripts.cycle_demo
MZ_REQUIRED=1 uv run pytest -q tests/engine/test_prefix.py
MZ_REQUIRED=1 uv run pytest -q tests/engine/test_cycle.py
```

An order reads a policy with `ctx.rows`, awaits a maintained hold and awaits a committed notification. The two returned receipts form the workflow output.

| Change | Provider work | Indexed materialized output |
| --- | --- | --- |
| Order tea | Hold tea, then send the notification | `held-tea/sent-receipt` |
| Change the order to coffee | Replace tea using the previous receipt | `held-coffee/sent-receipt` |
| Disable coffee in the policy view | Release coffee using its receipt | `disabled` |

The same commit receipt serves both orders. The disabled decision can publish before release finishes. A completed decision describes desired state. Only an awaited result establishes that the corresponding action has settled.

## One resolver, three transactions

The [driver](../../src/mz_workflows/runtime/cycle.py) pins each decision to a closed prefix and appends every touched key in one blind insert. Writers can append while the ordering relay is paused. The relay records whole native timestamps once subscription progress passes them. [Recursive SQL](../../src/mz_workflows/runtime/sql/prefix.sql) rejects the whole proposal if any touched key has a surviving earlier write since its pin. Only a winner advances versions.

| Proposal | Read dependencies | Writes, also checked for conflicts |
| --- | --- | --- |
| Evaluation | Every declared resource, including a missing receipt | Proof keyed by workflow and driver key |
| Reservation | Exact proof owner version | Fresh operation, resource, applicable business and provider buckets |
| Settlement | Open operation from an immutable reservation | Settlement keyed by operation, resource, same buckets |

A resource identifies either a hold local to an owner or a shared commit key. Bucket keys protect aggregate reads. Even if two different resources both fit the last unit at the pin, only one transaction can advance that bucket. The other worker must read capacity again. Expiration can only reduce usage, so it needs no version write. Limits stay fixed.

[Operation views](../../src/mz_workflows/runtime/sql/cycle.sql), [proofs](../../src/mz_workflows/runtime/sql/nodes.sql) and [request views](../../src/mz_workflows/runtime/sql/requests.sql) derive eligibility. The evaluator reads the driver, dynamic fetches, receipt answers and prefix at one Materialize timestamp. The SDK evidence verifier binds answers to the invocation. A waiting proof enables its awaited requests. Settled answers wake the evaluator. A completed proof, a future sleep or a witnessed driver withdrawal can release omitted holds. A suspended evaluation cannot infer a release from an omission.

`workflow_outputs` contains only completed, currently valid results. Invalidating evidence retracts the value immediately, even while a replacement is pending. This is a current-value experiment. The deployed runtime retains the last published value under its own publication rules.

## Two races that matter

**A proof can win and still be stale.** External rows and their TTLs change outside the transaction log. The `live` view compares each recorded value or absence and consumed receipt with current indexed state. A stale proof cannot publish or authorize delivery. The same work row can persist across a winning stale evaluation or a losing reservation. Each evaluator rechecks eligibility after either verdict because there may be no second positive subscription update.

**An authorized call can outlive its owner.** A single subscriber receives one positive row per closed reservation and launches independent exchanges. Immediately before sending, it reads `delivery` by operation. The proof and desired target must still match. Otherwise a skipped settlement refunds both reservations and leaves the commit identity available. The authorization read is the boundary. An input change after that read cannot cancel an external call.

A definitive reply stays bound to that operation. Another reservation can advance a shared meter and cause the settlement to lose. The worker resubmits the same reply against a fresh prefix, without calling the provider again. If the owner has meanwhile withdrawn a hold, the successful receipt lets SQL request its release. Requiring the old owner proof at settlement would strand the reply and its capacity.

## Capacity and evidence

An open operation reserves its full quote for as long as it remains open. On success or definitive refusal the business cost and measured provider usage remain charged until the native settlement timestamp plus the configured window. Absent usage costs the full quote. Cleanup has a separate provider bucket and consumes no business capacity. The demo settles one business unit, four provider units and one cleanup unit.

The [cycle tests](../../tests/engine/test_cycle.py) drive live subscriptions and also pause individual cuts to force specific races. They check competing reservations, duplicate and conflicting settlements, stale proofs, TTL expiry, overlapping sends, shared commits, withdrawal, refusal, open and settled windows, indexed plans and removal of rejected transactions. If [maintenance](2026-12-14-history.md) retires a verdict before its subscriber reads it, the worker rechecks indexed eligibility. Only an open operation can resubmit a settlement.

The [formal checks](../../formal/MODEL.md#native-order-reservation-cycle) cover a bounded interleaving model and two inductive projections. They complement the executable tests. Equivalence between every SQL transition and the models remains unproved.

## Scope

This reference starts empty with one uninterrupted ordering feed, one reservation consumer and any fixed positive number of evaluators. Each operation gets a definitive answer, with measured usage bounded by its quote. Inputs are complete, with unique increasing revisions per key. Shared commit keys refer to identical requests. Progress requires eventual stability and capacity. There is no fairness guarantee under continual contention.

This walkthrough focuses on a root workflow with row reads and actions. The [general graph experiment](2026-12-14-native-graph.md) covers nested nodes, loops, observations, steps and timers on the same resolver. Runtime failure, resuming subscriptions, upgrades and ambiguous provider outcomes are outside the model. The single consumer assumption is essential to the send count. The experiment makes no remote exactly-once guarantee and changes no deployed code.
