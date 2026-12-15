# Materialized workflow implementation

## DDIR branch

Follow the [DDIR runtime plan](docs/plans/2026-12-15-ddir-runtime.md) on `ddir-runtime` only. Never merge this branch into `main`. Keep the SQL engine through the first end-to-end DDIR quote. Then remove it here and use a separate checkout of [`a63416b`](https://github.com/sjwiesman/mz-agents/tree/a63416b7f4b2678349b2f11915764d234c78bd30) for SQL comparisons. Keep Materialize for application inputs and public outputs.

### Stage 0

[The resolver](src/mz_workflows/ddir/resolver.ddp) carries winning versions and values across epochs. Run `scripts/build_ddir.sh` and `uv run pytest -q tests/ddir/test_resolver.py`. The tests compare 100 epochs to a serial execution on one and four dataflow workers and hold a delayed read through an update and compaction.

### Stage 1

[The quote](tests/ddir/test_quote.py) runs on a real Materialize subscription, DDIR and two WebSocket workers. The test delays one fetch until a second worker has published a result using a newer price. The [README](README.md#where-ddir-differs-from-sql) tracks observable differences and feature coverage.

## SQL engine reference

[One native ordering feed and one dispatch feed](docs/protocol.md#worker-concurrency) drive the installed runtime. It uses the same resolver for graph proofs, reservations, settlement and permanent decisions. Each key carries its own version bound. A fresh shortage can publish an explicit subset of alternate writes without changing any balance. See the [implementation decision](docs/plans/2026-12-14-blind-writes.md) for limits and measurements. The [implementation checklist](docs/plans/2026-12-13-materialize-implementation.md) and [design](docs/plans/2026-12-12-materialize-rewrite.md) record the earlier stages.

The [formal model](formal/MODEL.md) maps the installed SQL to the resolver proof, bounded counterexamples and engine tests. Run `formal/spec/check.sh` and `formal/lean/check.sh` for the installed semantics. Both commands accept `--research` for the separate freeze experiment. The default checks cover allocation, reconciliation and final publication.

## Simplifications in the installed engine

- Actions and observables accept `timeout_ms`. Automatic retries and operation-shaped action handlers remain in the comparison fixtures. Registering an agent in `loops` includes its model. Each tool still needs the enclosing function’s explicit grants.
- [Saga verification](src/mz_workflows/saga.py) derives compensation from owned receipts. Ordinary resource checks reject duplicate requests. SQL sees the transfer delay on a declaration. A missing delay forbids transfer, zero permits immediate transfer, and a positive delay measures continuous ownership.
- [Graph repair](src/mz_workflows/runtime/sql/graph.sql) uses the same positioned witnesses for invalidation and repair. One indexed lookup returns the affected path. [Reachability](src/mz_workflows/runtime/sql/nodes.sql) distinguishes active membership from retained work in one recursive traversal.
- [Admission](src/mz_workflows/runtime/sql/requests.sql) checks a set of quota charges atomically. Step sealing and promotion share a local copy after a fresh authorization read. [Replay tests](tests/engine/test_freezes.py) cover an earlier live use of the same helper and a changed guard.

## Shared actions and sagas

[Action lifecycles](README.md#declare-actions) share the resource key across workflows. [Lifecycle scenarios](tests/engine/test_lifecycle.py) exercise promotion, exclusive ownership, settlement and cleanup. [Sagas](docs/coordination.md#reverse-compensation) compile to sequential commits, with the original operation identifying each compensation. Shared maintenance by multiple owners and provider-specific promotion remain open research questions.

[Fixed-unit allocations](README.md#allocate-shared-capacity) run as local actions. The [checkout example](examples/workflows/checkout/app.py) holds inventory and credit together. The [validation report](docs/plans/2026-12-15-local-actions.md) covers dynamic inputs, ownership, compensation and contention. Run `MZ_REQUIRED=1 uv run pytest -q tests/engine/test_local_actions.py`. Oldest-feasible priority is an experimental alternative to proposal order.

[Externally applied allocations](README.md#when-the-warehouse-reports-remaining-stock) reconcile fresh quantity reads with provider settlement through the shared resolver. The [warehouse demo](examples/workflows/warehouse/demo.py) exercises the live path. The [stock study](docs/plans/2026-12-15-stock-only.md) compares this with passive stock reports. Run `MZ_REQUIRED=1 uv run pytest -q tests/engine/test_stock_only.py`.

[Final decisions](README.md#publish-a-final-decision) publish single results and bounded ordered pages through the existing resolver. The [live tests](tests/engine/test_finalize.py) cover guard loss, withdrawal, competing writers, typed consumers, dependencies on other final decisions, checkpoint replay and page advancement. Run `MZ_REQUIRED=1 uv run pytest -q tests/engine/test_finalize.py`. Per-member capacity decisions within ordered pages remain experimental.

A single final result can carry a [signed capacity policy](README.md#bind-capacity-to-a-final-result) and independently [wait for an outcome from a view](README.md#wait-for-a-view-before-publishing-a-decision). One decision key advances from pending to terminal. The resolver sums live units and fixed holds separately, including conversions and releases inside the same timestamp. The [resolution tests](tests/engine/test_resolution.py) cover first publication, withdrawal, overlapping transfers, lost quotes, revaluation and checkpoint replay. The [trading demo](examples/workflows/trading/demo.py) implements approval and expiry in [application SQL](examples/workflows/trading/inputs.sql). The [desk tests](tests/engine/test_trading_desk.py) exercise competing votes and timeout with a delayed ordering relay.

## Experiments

The [inventory reconciliation study](docs/plans/2026-12-15-reconciliation.md) tests complete balance reports and per-order warehouse movements against the same allocation resolver. It separates outstanding quantities, warehouse cleanup and permanent action receipts. Run `MZ_REQUIRED=1 uv run pytest -q tests/engine/test_reconciliation.py`.

The [capacity study](docs/plans/2026-12-15-capacity.md) evaluates [candidate SDK examples](tests/reference/capacity_examples.py) for inventory, transfers, trading and rolling provider limits. The [value-based reference](tests/reference/capacity.py) uses the installed resolver to exercise signed changes, separate prerequisites and permanent denials. Run `MZ_REQUIRED=1 uv run pytest -qs tests/engine/test_capacity.py`.

The [workflow admission study](docs/plans/2026-12-15-workflow-admission.md) recommends an ordered page as the driver, a keyed capacity read and atomic publication by trade ID. The [WebSocket comparison](tests/engine/test_booking_fold.py) checks plain Python and incremental loops against the ordered SQL reference. Run `MZ_REQUIRED=1 uv run pytest -qs tests/engine/test_booking_fold.py`.

The [final decisions proposal](docs/plans/2026-12-15-final-decisions.md) tests trade booking, approvals and expiry over the installed resolver. The [executable reference](tests/engine/test_booking.py) compares ordinary conflict checks, parallel capacity checks and ordered SQL batches. Run `MZ_REQUIRED=1 uv run pytest -qs tests/engine/test_booking.py`.

The [maintenance benchmark](docs/plans/2026-12-14-repeat-row.md) compares the installed bounded retraction path with batched ID deletion and a full scan of eligible rows. Run `uv run python -m scripts.repeat_row_bench` with `MZ_URL` pointing to a disposable, explicitly enabled instance.

The [local freeze study](docs/plans/2026-12-14-freezes.md) compares step sealing and resource promotion. The common local copy runs at the existing delivery gate. A combined transaction saves a resolver round but moves the cancellation cutoff earlier and adds transitive dependency checks. The combined path stays in the [executable reference](tests/engine/test_freezes.py) to preserve the later cancellation cutoff in the installed engine. Run `uv run python -m scripts.freeze_bench`.

The [successful-history experiment](docs/plans/2026-12-14-history.md) checkpoints a closed prefix, keeps the graph needed for repair and measures competing reservations across rolling budget buckets. Run `uv run python -m scripts.history_bench`. The current benchmark checks that four fitting requests share a bucket with no lost proposals.

The [general graph experiment](docs/plans/2026-12-14-native-graph.md) runs the shared node and loop planner over native-order transactions. It includes measured repair costs, a suspension regression and a recommendation about adoption. Run `uv run python -m scripts.graph_bench` to exercise trace and installed input adapters.

The [workflow and reservation cycle](docs/plans/2026-12-14-reservation-cycle.md) uses the same SQL resolver for a workflow proof, an action reservation and its settlement. Run `uv run python -m scripts.cycle_demo` to watch an awaited hold change, a commit receipt get reused and the hold get released.

The [live subscription experiment](docs/plans/2026-12-14-native-order.md) tests blind appends, SQL conflict resolution and cleanup of rejected proposals in isolation. Run `uv run python -m scripts.prefix_demo`.

The [keyed certification experiment](docs/plans/2026-12-14-optimistic-admission.md) remains a [test-only comparison](tests/baseline/README.md).

## Coordination

The [usage contracts](docs/coordination.md) cover exclusive claims, ordered delivery, review inboxes, compensating commits and a bounded worker pool. The [seat claim](examples/workflows/claims/app.py) uses a final allocation against one available unit. Applications supply any required event ordering through views. See [the coordination gallery](tests/examples/test_coordination.py) and [parallel execution](tests/engine/test_parallel.py).

## Application examples

The [example guide](examples/README.md) compares workflow and agent scenarios with published workflows and agents. The [coordination tests](tests/examples/test_coordination.py) run the ordered and concurrent workflows. The [gallery tests](tests/examples/test_gallery.py) run freight recovery, cash application and quality containment with local model fixtures on Materialize. [Agent engine tests](tests/engine/test_agents.py) also cover worker replacement and late answers.

## Regression inventory

The [last prototype tree](https://github.com/sjwiesman/mz-agents/tree/9372e89) preserves the previous [plan](https://github.com/sjwiesman/mz-agents/blob/9372e89/PLAN.md), dependencies, tests and examples. Port each invariant when its feature lands.

| Prototype area | Rewrite coverage or destination |
| --- | --- |
| Engine invocation, reachability, deployment and narrow reads | [Installation](tests/engine/test_install.py), [pinned reads](tests/engine/test_read_path.py) and [graph](tests/engine/test_node_repair.py) |
| Canonical values, wire fixtures and worker dispatch | [Read protocol](tests/protocol/test_contract.py) and restart scenarios |
| Gate, commit, takeback, rules and argument replacement | [Ownership traces](tests/engine/test_node_ownership.py), [reservation tests](tests/engine/test_cycle.py) |
| Seals, budgets, TTL and maintenance | [Quota tests](tests/engine/test_quota.py), [graph](tests/engine/test_native_graph.py) and [collection](tests/engine/test_history.py) |
| Replay, forest oracle, nested loops and scaling | [SQL costs](tests/engine/test_span_cost.py), [wire costs](tests/engine/test_loop_cost.py), [cold comparison](tests/engine/test_loops.py), [nested waits](tests/engine/test_loop_waits.py) and [recovery](tests/engine/test_loop_recovery.py) |
| Policy, toolbox and examples | [Agent harness](src/mz_workflows/agents/__init__.py), [typed tools](tests/protocol/test_agents.py) and [quality routing](tests/engine/test_agents.py) |
| Client events, approval, held peeks, legacy integrations and rollout | Retired with their mechanisms |

Run the [invoice demo](README.md#try-it-locally) after each read-path change. Run the engine suites one file at a time.

```sh
uv run pytest -q tests/protocol
MZ_REQUIRED=1 uv run pytest -q tests/examples
for suite in tests/engine/test_*.py; do
  MZ_REQUIRED=1 uv run pytest -q "$suite" || exit 1
done
```
