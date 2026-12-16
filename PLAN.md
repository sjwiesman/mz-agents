# Materialized workflow implementation

## DDIR branch

Follow the [DDIR runtime plan](docs/plans/2026-12-15-ddir-runtime.md) on `ddir-runtime` only. Never merge this branch into `main`. Use a separate checkout of [`a63416b`](https://github.com/sjwiesman/mz-agents/tree/a63416b7f4b2678349b2f11915764d234c78bd30) for SQL comparisons. Keep Materialize for application inputs and public outputs.

### Stage 0

[The resolver](src/mz_workflows/ddir/resolver.ddp) carries winning versions and values across epochs. Run `scripts/build_ddir.sh` and `uv run pytest -q tests/ddir/test_resolver.py`. The tests compare 100 epochs to a serial execution on one and four dataflow workers and hold a delayed read through an update and compaction.

### Stage 1

[The quote](tests/ddir/test_quote.py) runs on a real Materialize subscription, DDIR and two WebSocket workers. The test delays one fetch until a second worker has published a result using a newer price. The [README](README.md#where-ddir-differs-from-sql) tracks observable differences and feature coverage.

The [CLI test](tests/ddir/test_cli.py) runs install, run, serve and maintain in a fresh database. The only SQL in the runtime is the bridge. DDIR owns work selection and state. The [SQL engine tests](https://github.com/sjwiesman/mz-agents/tree/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine) and [benchmark scripts](https://github.com/sjwiesman/mz-agents/tree/a63416b7f4b2678349b2f11915764d234c78bd30/scripts) run from the SQL checkout. Port each feature's behavior tests to this branch as it becomes available.

### Stage 2

[Assignment](src/mz_workflows/ddir/assignment.ddp) matches free slots in parallel at one cut. A four-slot oracle checks substitutions, duplicate completions and continuously hot owners across 40 epochs. [Resolver tests](tests/ddir/test_resolver.py) include equal payloads at newer versions, delayed read-only dependencies, a 32-ticket chain and compaction. Run `uv run python -m scripts.compare_resolver` with the SQL baseline commit available in Git and a reachable Materialize. This compares ordinary OCC only. The seeded run matched 799 tickets, including 566 retries, across 100 closed epochs.

### Stage 3

[Graph maintenance](src/mz_workflows/ddir/graph.ddp) joins calls by scoped question and exact consumed answer. Equal child answers repair parents inside the dataflow. A changed boundary asks the existing SDK to compose the affected range using pinned hits. [Graph tests](tests/ddir/test_graph.py) cover output reads, blocked children, switching branches, sealing and selective re-execution with two different transition budgets. The active graph is retained by reachability. A previous complete answer stays available for diagnostics. Retaining a disconnected suffix across a suspension and moving changed range composition entirely inside the dataflow are still open.

### Stage 4

[Receipts](src/mz_workflows/ddir/receipts.ddp) attach observations and actions to the graph. [Offers](src/mz_workflows/ddir/providers.ddp) require current authority at dispatch and a second check before send. [Delivery tests](tests/ddir/test_providers.py) withdraw an owner on both sides of that check, share a rolling limit across two workers and expire a cached observation on an idle source. Run the [invoices demo](examples/workflows/invoices/demo.py) to exercise timer moves and receipt reuse. The [README](README.md#where-ddir-differs-from-sql) describes ordered admission and the remaining gaps.

### Stage 5

[Decisions](README.md#publish-a-final-decision) bind a permanent result per request. The [authority check](src/mz_workflows/ddir/authority.ddp) can require a live workflow answer at both binding and approval. [The dispatch desk](examples/agents/dispatch/README.md) exercises that check and shared rolling resources. See [the boundary tests](tests/ddir/test_authority.py) for same-cut updates, stale replies and changes after approval.

[Admission](src/mz_workflows/ddir/finals.ddp) guards input revisions, binds pages as a unit and settles pending decisions from the first eligible closed row. [Local operations](src/mz_workflows/ddir/operations.ddp) consume only the difference on replacement. [Stock samples](src/mz_workflows/ddir/samples.ddp) retire covered purchases without cumulative counters. Run `MZ_REQUIRED=1 uv run pytest -q tests/ddir/test_admission.py tests/examples`. The SQL bridge publishes balances, bindings and pending reviews together. The [README](README.md#where-ddir-differs-from-sql) records order, retry and arithmetic differences.

### Stage 6

[The evaluation](docs/ddir-evaluation.md) compares the same quote, loop, trading and scripted freight workloads on the SQL and DDIR branches. It includes a separate fixed-key retention probe, reproduction commands and limits on interpreting the timing results.

## Reference material

The [SQL implementation notes](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/PLAN.md) describe SQL-specific tests and studies. The [formal model](formal/MODEL.md) defines the shared semantics. Run `formal/spec/check.sh` and `formal/lean/check.sh` after changes.
