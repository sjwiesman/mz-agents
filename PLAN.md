# Materialized workflow implementation

Follow the [implementation checklist](docs/plans/2026-12-13-materialize-implementation.md) and [design](docs/plans/2026-12-12-materialize-rewrite.md). Stage 0 proves the logical graph. Stage 1 runs read-only workflows. Stage 2 implements actions, receipts and absolute timers. Stage 3 completes the seven primitives and adds provider budgets, bounded retries and maintenance. Stage 4 adds incremental loops over the same node graph. Stage 5 implements [agents](README.md#run-a-materialized-agent) and [measures the runtime](docs/plans/2026-12-13-scaling.md).

## Optimistic admission

The [successful-history experiment](docs/plans/2026-12-14-history.md) checkpoints a closed prefix, keeps the graph needed for repair and measures competing reservations across rolling budget buckets. Run `uv run python -m scripts.history_bench`. Shared capacity remains the main source of retries.

The [general graph experiment](docs/plans/2026-12-14-native-graph.md) runs the shared node and loop planner over native-order transactions. It includes measured repair costs, a suspension regression and a recommendation about adoption. Run `uv run python -m scripts.graph_bench` for the comparison.

The [workflow and reservation cycle](docs/plans/2026-12-14-reservation-cycle.md) uses the same SQL resolver for a workflow proof, an action reservation and its settlement. Run `uv run python -m scripts.cycle_demo` to watch an awaited hold change, a commit receipt get reused and the hold get released.

The [live subscription experiment](docs/plans/2026-12-14-native-order.md) tests blind appends, SQL conflict resolution and cleanup of rejected proposals separately from the deployed runtime. Run `uv run python -m scripts.prefix_demo`.

[The design and measurements](docs/plans/2026-12-14-optimistic-admission.md) explain SQL certification, shared budgets and maintenance across runtimes. See the [protocol](docs/protocol.md#worker-concurrency), [concurrent writers](tests/engine/test_optimistic.py) and [offline recovery](docs/protocol.md#abandoned-writers).

## Coordination

The [coordination plan](docs/plans/2026-12-13-materialize-coordination.md) and [usage contracts](docs/coordination.md) cover an optional ordered journal, exclusive claims, ordered delivery, agent mailboxes, review inboxes, compensating commits and a bounded worker pool. See [concurrent append](tests/engine/test_journal.py), [ordered recovery](tests/engine/test_ordered.py), [inverse recovery](tests/engine/test_saga.py) and [parallel execution](tests/engine/test_parallel.py).

## Application examples

The [example guide](examples/README.md) compares fifteen scenarios with published workflows and agents. The [coordination tests](tests/examples/test_coordination.py) run the ordered and concurrent workflows. The [gallery tests](tests/examples/test_gallery.py) exercise the new scenarios, the shipment lookup and the supervisor with local model fixtures on Materialize. [Agent engine tests](tests/engine/test_agents.py) also cover worker replacement and late answers.

## Regression inventory

The [last prototype tree](https://github.com/sjwiesman/mz-agents/tree/9372e89) preserves the previous [plan](https://github.com/sjwiesman/mz-agents/blob/9372e89/PLAN.md), dependencies, tests and examples. Port each invariant when its feature lands.

| Prototype area | Rewrite coverage or destination |
| --- | --- |
| Engine invocation, reachability, deployment and narrow reads | [Installation](tests/engine/test_install.py), [pinned reads](tests/engine/test_read_path.py) and [graph](tests/engine/test_node_repair.py) |
| Canonical values, wire fixtures and worker dispatch | [Read protocol](tests/protocol/test_contract.py) and restart scenarios |
| Gate, commit, takeback, rules and argument replacement | [Ownership traces](tests/engine/test_node_ownership.py), [admission and crash tests](tests/engine/test_effects.py) |
| Seals, budgets, TTL and maintenance | [Provider tests](tests/engine/test_providers.py) and [interrupted cleanup](tests/engine/test_maintenance.py) |
| Replay, forest oracle, nested loops and scaling | [SQL costs](tests/engine/test_span_cost.py), [wire costs](tests/engine/test_loop_cost.py), [cold comparison](tests/engine/test_loops.py), [nested waits](tests/engine/test_loop_waits.py) and [recovery](tests/engine/test_loop_recovery.py) |
| Policy, toolbox and examples | [Agent harness](src/mz_workflows/agents/__init__.py), [typed tools](tests/protocol/test_agents.py) and [supervisor](tests/engine/test_agents.py) |
| Client events, approval, DDIR, held peeks, legacy integrations and rollout | Retired with their mechanisms |

Run the [invoice demo](README.md#try-it-locally) after each read-path change. Run the engine suites one file at a time.

```sh
uv run pytest -q tests/protocol
MZ_REQUIRED=1 uv run pytest -q tests/examples
for suite in tests/engine/test_*.py; do
  MZ_REQUIRED=1 uv run pytest -q "$suite" || exit 1
done
```
