# Materialized workflow implementation

## Current engine

[One native ordering feed and one dispatch feed](docs/protocol.md#worker-concurrency) drive the installed runtime. It uses the same resolver for graph proofs, reservations, settlement and optional journal writes. See the [implementation decision](docs/plans/2026-12-14-blind-writes.md) for limits and measurements. The [implementation checklist](docs/plans/2026-12-13-materialize-implementation.md) and [design](docs/plans/2026-12-12-materialize-rewrite.md) record the earlier stages.

## Shared actions and sagas

[Action lifecycles](README.md#declare-actions) share the resource key across workflows. [Lifecycle scenarios](tests/engine/test_lifecycle.py) exercise promotion, exclusive ownership, settlement and cleanup. [Sagas](docs/coordination.md#reverse-compensation) compile to sequential commits, with the original operation identifying each compensation. Shared maintenance by multiple owners and provider-specific promotion remain open research questions.

## Experiments

The [local freeze study](docs/plans/2026-12-14-freezes.md) compares step sealing and resource promotion. Use a common local copy at the existing delivery gate. A combined transaction saves a resolver round but moves the cancellation cutoff earlier and adds transitive dependency checks. Keep it in the [executable reference](tests/engine/test_freezes.py) pending a decision on that behavior. Run `uv run python -m scripts.freeze_bench`.

The [successful-history experiment](docs/plans/2026-12-14-history.md) checkpoints a closed prefix, keeps the graph needed for repair and measures competing reservations across rolling budget buckets. Run `uv run python -m scripts.history_bench`. The current benchmark checks that four fitting requests share a bucket with no lost proposals.

The [general graph experiment](docs/plans/2026-12-14-native-graph.md) runs the shared node and loop planner over native-order transactions. It includes measured repair costs, a suspension regression and a recommendation about adoption. Run `uv run python -m scripts.graph_bench` to exercise trace and installed input adapters.

The [workflow and reservation cycle](docs/plans/2026-12-14-reservation-cycle.md) uses the same SQL resolver for a workflow proof, an action reservation and its settlement. Run `uv run python -m scripts.cycle_demo` to watch an awaited hold change, a commit receipt get reused and the hold get released.

The [live subscription experiment](docs/plans/2026-12-14-native-order.md) tests blind appends, SQL conflict resolution and cleanup of rejected proposals in isolation. Run `uv run python -m scripts.prefix_demo`.

The [keyed certification experiment](docs/plans/2026-12-14-optimistic-admission.md) remains a [test-only comparison](tests/baseline/README.md).

## Coordination

The [coordination plan](docs/plans/2026-12-13-materialize-coordination.md) and [usage contracts](docs/coordination.md) cover an optional ordered journal, exclusive claims, ordered delivery, agent mailboxes, review inboxes, compensating commits and a bounded worker pool. See [concurrent append](tests/engine/test_journal.py), [the coordination gallery](tests/examples/test_coordination.py) and [parallel execution](tests/engine/test_parallel.py).

## Application examples

The [example guide](examples/README.md) compares sixteen scenarios with published workflows and agents. The [coordination tests](tests/examples/test_coordination.py) run the ordered and concurrent workflows. The [gallery tests](tests/examples/test_gallery.py) exercise the new scenarios, the shipment lookup and the supervisor with local model fixtures on Materialize. [Agent engine tests](tests/engine/test_agents.py) also cover worker replacement and late answers.

## Regression inventory

The [last prototype tree](https://github.com/sjwiesman/mz-agents/tree/9372e89) preserves the previous [plan](https://github.com/sjwiesman/mz-agents/blob/9372e89/PLAN.md), dependencies, tests and examples. Port each invariant when its feature lands.

| Prototype area | Rewrite coverage or destination |
| --- | --- |
| Engine invocation, reachability, deployment and narrow reads | [Installation](tests/engine/test_install.py), [pinned reads](tests/engine/test_read_path.py) and [graph](tests/engine/test_node_repair.py) |
| Canonical values, wire fixtures and worker dispatch | [Read protocol](tests/protocol/test_contract.py) and restart scenarios |
| Gate, commit, takeback, rules and argument replacement | [Ownership traces](tests/engine/test_node_ownership.py), [reservation tests](tests/engine/test_cycle.py) |
| Seals, budgets, TTL and maintenance | [Quota tests](tests/engine/test_quota.py), [graph](tests/engine/test_native_graph.py) and [collection](tests/engine/test_history.py) |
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
