# Materialized workflow implementation

## DDIR runtime

Follow the [DDIR runtime plan](docs/plans/2026-12-15-ddir-runtime.md). The earlier SQL engine is on [`sql-runtime`](https://github.com/sjwiesman/mz-agents/tree/sql-runtime). Never merge that branch into `main`. Use a separate checkout of [`a63416b`](https://github.com/sjwiesman/mz-agents/tree/a63416b7f4b2678349b2f11915764d234c78bd30) for SQL comparisons. Keep Materialize for application inputs and public outputs.

### Testing and reliability

The [testing strategy](docs/plans/2026-12-24-testing-strategy.md) starts with missing CI coverage and a reproducible check for stalled work. It maps runtime guarantees to tests, failure injection, formal checks and rollout criteria.

### Worker failure, upgrades and simulation

The [plan](docs/plans/2026-12-27-worker-failure-and-simulation.md) removes nondeterminism from the runtime, defines what happens when user code fails or changes, and checks both with a deterministic simulator. It covers the boundary between the runtime and workers. Reconnecting to Materialize is out of scope.

The [next plan](docs/plans/2026-12-27-shared-connection.md) lets a worker process run several workers over one connection. It is done in all three SDKs. The dataflow spreads jobs over processes and finds out which job kills them.

The [simulation coverage plan](docs/plans/2026-12-27-simulation-coverage.md) describes gaps in the original checks. The [findings log](docs/simulation-findings/README.md) records the results of extending the simulator across admission, delivery, upgrades and shared connections.

The [process isolation plan](docs/plans/2026-12-27-process-isolation.md) covers the loss of process death history when a build rollback temporarily suspends an evaluation.

The [simulation failure plan](docs/plans/2026-12-27-simulation-failures.md) covers the findings from CI and nightly search on `7fb542c6`, including how to distinguish a bad worker request from a bad admission or publication.

### DDIR types

The [DDIR type plan](docs/plans/2026-12-24-ddir-types.md) fixes zero quantities in waiting requests and introduces native options, enums and named records inside the runtime. The DDIR codec stays private to the runtime. SDKs in any language use the unchanged [portable contracts](docs/contracts.md) and [worker protocol](docs/protocol.md).

### Pinned reads and grouped waits

[Resolve pinned questions in DDIR](docs/plans/2026-12-17-ddir-pinned-queries.md) separates the indexed answers needed by the worker from the dependency decisions at finish. The [tests](tests/ddir/test_pinned.py) exercise the same scalar program at interleaved assignment pins. The [wait query](src/mz_workflows/runtime/ddp/waits.ddp) imports receipts for two or more members. One member still uses direct peeks. [Measurements](docs/ddir-ephemeral-queries.md) and [lifecycle tests](tests/ddir/test_waits.py) cover the tradeoff and slot reuse. The remaining pump work includes quiescence, usage enforcement and publication.

### Agents and the smaller API

The [design](docs/plans/2026-12-23-agent-api.md) gives the public API, the agent loop and the order of work. The [agent package](src/mz_workflows/agents/) holds the [loop](src/mz_workflows/agents/agent.py), the [tools](src/mz_workflows/agents/tools.py) and the adapters. Run `uv run --all-extras pytest -q tests/protocol/test_agents.py tests/protocol/test_adapters.py` for the loop and the adapters without an engine, and `MZ_REQUIRED=1 uv run pytest -q tests/examples/test_gallery.py -k test_agent` for the seven agents.

[Unknown outcomes](src/mz_workflows/runtime/ddp/program/doubts.ddp) and [reasons for refusals](src/mz_workflows/runtime/ddp/program/reasons.ddp) let an agent react to what went wrong. [Engine tests](tests/ddir/test_doubts.py) and the [mixed comparison](tests/ddir/test_mixed.py) cover the balances. Run `MZ_REQUIRED=1 uv run pytest -q tests/ddir/test_unknown.py` for timeouts, lookups, settling by hand, undos and sagas.

### Admission over one ledger

The [implementation plan](docs/plans/2026-12-22-ledger-implementation.md) gives every kind of request one rule over shared balances. The [design](docs/plans/2026-12-22-ledger-admission.md) gives the API. Final decisions, allocations and provider calls use it through [ledger.ddp](src/mz_workflows/runtime/ddp/program/ledger.ddp). Run `uv run pytest -q tests/ddir/test_ledger.py tests/ddir/test_calls.py` for the runtime behavior. Run `uv run pytest -q tests/ddir/test_mixed.py` to compare random runs of the whole program with a model of the contract. Run `uv run pytest -q tests/ddir/functions/test_ledger.py` to compare the rule with a serial interpreter.

### Worker protocol v2

[Implementation and measurements](docs/plans/2026-12-17-ddir-fact-stream.md) cover the breaking [worker protocol](docs/protocol.md), staged facts, assignment identity and delivery dispositions. The Python runtime and DDIR program share [one package](src/mz_workflows/runtime/). The synchronous read API is unchanged.

### Stage 0

[The general reference](tests/ddir/general.ddp) carries winning versions and values across epochs. The installed [resolver](src/mz_workflows/runtime/ddp/program/resolver.ddp) keeps guarded source versions only. Run `scripts/build_ddir.sh` and `uv run pytest -q tests/ddir/test_resolver.py`. The tests compare 100 epochs to a serial execution and hold a delayed read through an update and compaction.

### Stage 1

[The quote](tests/ddir/test_quote.py) runs on a real Materialize subscription, DDIR and two WebSocket workers. The test delays one fetch until a second worker has published a result using a newer price. The [README](docs/sql-comparison.md) tracks observable differences and feature coverage.

The [CLI test](tests/ddir/test_cli.py) runs install, run, serve and maintain in a fresh database. The only SQL in the runtime is the bridge. DDIR owns work selection and state. The [SQL engine tests](https://github.com/sjwiesman/mz-agents/tree/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine) and [benchmark scripts](https://github.com/sjwiesman/mz-agents/tree/a63416b7f4b2678349b2f11915764d234c78bd30/scripts) run from the SQL checkout. Port each feature's behavior tests to this branch as it becomes available.

### Stage 2

[Assignment](src/mz_workflows/runtime/ddp/program/assignment.ddp) matches free slots in parallel at one cut. A four-slot oracle checks substitutions, duplicate completions and continuously hot owners across 40 epochs. [Resolver tests](tests/ddir/test_resolver.py) include equal payloads at newer versions, delayed read-only dependencies, a 32-ticket chain and compaction. Run `uv run python -m scripts.compare_resolver` with the SQL baseline commit available in Git and a reachable Materialize. This compares ordinary OCC only. The seeded run matched 799 tickets, including 566 retries, across 100 closed epochs.

### Stage 3

[Graph maintenance](src/mz_workflows/runtime/ddp/program/graph.ddp) joins calls by scoped question and exact consumed answer. Equal child answers repair parents inside the dataflow. The [SDK](src/mz_workflows/sdk/loops.py) builds loops from calls, so the graph needs no rule for them. [Graph tests](tests/ddir/test_graph.py) cover output reads, blocked children, switching branches, sealing and selective re-execution with two different transition budgets. The active graph is retained by reachability. A previous complete answer stays available for diagnostics. Retaining disconnected suffixes and discovering new range children without an SDK traversal remain open.

### Stage 4

[Receipts](src/mz_workflows/runtime/ddp/program/receipts.ddp) attach observations and actions to the graph. [Offers](src/mz_workflows/runtime/ddp/program/providers.ddp) require current authority at dispatch and a second check before send. [Delivery tests](tests/ddir/test_providers.py) withdraw an owner on both sides of that check, share a pool across two workers, raise a live limit under a waiting call and expire a cached observation on an idle source. Run the [invoices demo](examples/workflows/invoices/demo.py) to exercise timer moves and receipt reuse. The [README](docs/sql-comparison.md) describes the order in which calls start and the remaining gaps.

### Stage 5

[Admission](src/mz_workflows/runtime/ddp/program/admission.ddp) guards input revisions, binds pages as a unit and settles pending decisions from the first eligible closed row. [Local operations](src/mz_workflows/runtime/ddp/program/allocations.ddp) consume only the difference on replacement. [Stock samples](src/mz_workflows/runtime/ddp/program/samples.ddp) retire covered purchases without cumulative counters. Run `MZ_REQUIRED=1 uv run pytest -q tests/ddir/test_admission.py tests/examples`. The SQL bridge publishes balances, bindings and pending reviews together. The [README](docs/sql-comparison.md) records order, retry and arithmetic differences.

### Stage 6

[The evaluation](docs/ddir-evaluation.md) compares the same quote, loop, trading and scripted freight workloads on the SQL and DDIR branches. It includes a separate fixed-key retention probe, reproduction commands and limits on interpreting the timing results.

## Ranked dispatch and source guards

The [formal model](formal/MODEL.md#ddir-assignment-and-guarded-publication) checks the conditions for dropping the recursive matching and ordinary owner conflict loops. The listener supplies its lifetime pool limit to [assignment](src/mz_workflows/runtime/ddp/program/assignment.ddp). It validates exclusive owners and exact completions before forwarding [guarded writes](src/mz_workflows/runtime/ddp/program/resolver.ddp). Business admission retains its own ordering and resource checks. [Measurements and reproduction](docs/ddir-research.md#measurements) cover both substitutions.

## Native source time

The [engine](packages/runtime/src/mz_workflows_runtime/engine.py) closes DDIR through Materialize subscription progress. The [timeline tests](tests/ddir/test_timeline.py) check reply fences, exact assignment pins across sparse progress, timer cancellation and a restock at receipt time. [The formal model](formal/MODEL.md#native-source-time) covers the timing rules. The earlier performance measurements predate this scheduling change.

## Worker failure and simulation

The [plan](docs/plans/2026-12-27-worker-failure-and-simulation.md) makes the runtime survive lost workers, failing code and new builds. The runtime is a function of one ordered input, so [a recorded session replays exactly](docs/protocol.md#one-ordered-input). The [simulator](docs/simulation.md) searches for faults that break it. It needs no database. [failures.ddp](packages/runtime/src/mz_workflows_runtime/ddp/program/failures.ddp) decides what follows a failure, and [blame.ddp](packages/runtime/src/mz_workflows_runtime/ddp/program/blame.ddp) which job has to run alone.

```sh
uv run pytest -q tests/simulation
MZ_REQUIRED=1 uv run pytest -q tests/ddir/test_replay.py
MZ_REQUIRED=1 uv run pytest -q tests/ddir/test_failures.py
MZ_REQUIRED=1 uv run pytest -q tests/ddir/test_upgrade.py
```

## Python runtime boundary

The [implementation plan and replay](docs/plans/2026-12-17-ddir-runtime-boundary.md) cover typed source guards, registrations, admission, proof edges, receipt visibility, spending, settlement and promotion. Handwritten DDP owns the fixed engine records. Application values stay JSON. The runtime validates wire requests once before lookup and binds trusted application callbacks to each invocation. DDIR checks page eligibility and every balance. The [deployment](src/mz_workflows/runtime/deployment.py) supplies persistent DDIR inputs with the first closed snapshot. The [input encoder](src/mz_workflows/runtime/inputs.py) translates source changes and worker events. The pump forwards verified terms without access to the application registry. The SDK discovers new loop children. Provision a fresh scratch schema for the typed mirror and input projections.

## Proposed next steps

[Stream worker facts into DDIR](docs/plans/2026-12-17-ddir-fact-stream.md) starts with a breaking worker protocol, then simplifies assignment and delivery. The goal is to remove the workflow graph from both Python processes while preserving one atomic decision per pinned invocation.

## DDIR research

The [standalone programs](https://github.com/sjwiesman/mz-agents/tree/c6908f9dd287ba48b75d83e41379b90a432c9355/research/ddir) test capturing first and stable offers and booking from a shared lane. [Source-time decisions](docs/ddir-research.md) describes the proposed SDK and open questions.

The [standing decisions design](docs/plans/2026-12-15-standing-decisions.md) proposes shared admission, alternatives and stateful views. Start with the [trading desk worked example](docs/plans/2026-12-15-standing-decisions.md#the-trading-desk).

The [awaitable admission proposal](docs/plans/2026-12-15-awaitable-admission.md) studies how to protect one reservation through an external action and generalize admission beyond sums.

The [net inventory proposal](docs/plans/2026-12-29-net-inventory.md) lets a pool follow a view that already subtracts sales. Its [prototype](research/posted/test_posted.py) patches the installed program and runs without Materialize.

## Reference material

The [SQL implementation notes](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/PLAN.md) describe SQL-specific tests and studies. The [formal model](formal/MODEL.md) defines the shared semantics. Run `formal/spec/check.sh` and `formal/lean/check.sh` after changes.
