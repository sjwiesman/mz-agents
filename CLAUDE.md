# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

mz-workflows runs *materialized workflows* on Materialize, with *materialized agents* (`mz_workflows.agents`) as a library built on them: an async Python function reads live, consistent data and declares the actions its decision calls for. When the data it read changes, it decides again, and the engine brings the actions in line: it places, updates, or undoes them. It is a POC; `README.md` and `docs/guide/` explain the model for users.

It is beta software. Never support version upgrades or backward compatibility: no migrations, format markers, dual readers, compatibility shims or downgrade paths. A change may alter stored data, the protocol or public APIs freely; an existing database is reset (`mz-workflows reset`) and a ddir WAL removed, never upgraded.

## Commands

Python 3.13 with uv. Most tests need a local Materialize:

```
docker run -d --name mz-workflows-dev -p 16875:6875 materialize/materialized:v26.47.0
uv sync
```

- Tests: `uv run pytest`. A single test: `uv run pytest tests/engine/test_gate.py::test_name`.
- Tests that need Materialize use the `mz` fixture (`tests/conftest.py`) and skip when it is unreachable; set `MZ_REQUIRED=1` to make them fail instead. `MZ_URL` overrides the default `postgresql://materialize@localhost:16875/materialize`.
- Run engine tests one file at a time; a full run piles up dataflows on the local Materialize. A test session never cleans up other runs. If a run is killed, clean up its leftover databases explicitly. A test that makes a database drops it in a `finally` (`Simulation.close` does, even when its start or stop fails).
- Lint/format: `uv run ruff check .` and `uv run ruff format .` (config in `pyproject.toml`; `docs/` and `formal/` are excluded).
- Before every commit, run `uv run ruff format .` and make sure `uv run ty check` passes with no errors.
- Run an example: `uv run python -m examples.workflows.refunds.demo` (`--keep` keeps the scratch database). Demos double as tests in `tests/examples`.
- CLI: `uv run mz-workflows {manifest,sql,deploy,retire,maintain,export,reset,stop,decide,why,rollout,serve,run,dev}`. `mz-workflows dev` deploys, runs the runtime, and connects a worker to it in one process.
- Golden files checked by tests, regenerate when the protocol changes:
  - `uv run python -m tests.protocol.vectors` writes `docs/conformance/vectors.json`
  - `uv run python -m tests.protocol.fixtures` writes `tests/protocol/blender/`
- ddir engine: `scripts/build_ddir.sh` builds `ddir_server` and prints `export MZ_WORKFLOWS_DDIR_SERVER=...`. Without it, ddir tests and the ddir parametrization of `tests/scenarios` skip.
- Formal models: `formal/spec/check.sh [Config ...]` (TLC; `Mut_*` configs are expected to be violated), `formal/lean/check.sh` (Lean, silent on success).

## Architecture

Two processes with a wire protocol between them (`docs/protocol.md`, `src/mz_workflows/protocol/`):

- **Runtime** (`src/mz_workflows/runtime/`, `mz-workflows run`) is the only thing that talks to Materialize. It decides nothing: engine SQL views decide, and the runtime's subscription loops move rows between Materialize and workers (`runtime.py` docstring lists the loops: Invoker, Caller, Effects, Sealer, StayWriter, CommitWriter). It listens on a WebSocket at `/connect` (`runtime/listener.py`), and workers dial it. `runtime/dispatch.py` hands out leases on worker connections, and `runtime/local.py` joins workers to a runtime in memory for tests. The deployed set, the manifests `mz-workflows deploy` recorded, lives in the engine (`runtime/deploy.py`): the runtime reads it at start and admits only workers whose manifest is in it. `schema.py` generates the per-workflow SQL from the deployed manifests; static engine SQL is in `runtime/sql/`. `docs/sql-deltas.md` records each change from the original Notion SQL and why.
- **SDK and workers** (`src/mz_workflows/sdk/`, `mz-workflows serve`): an `App` (`sdk/app.py`) lists one code version's workflows, observables, actions and views; `deploy`, `manifest` and rollout planning use it with no worker involved. `mz-workflows serve` runs worker processes (`sdk/supervisor.py`), each dialing the runtime's listener and serving the `App` over one connection (`sdk/worker.py`), with protobuf messages (`Invoke`, `Observe`, `Act`, defined in `proto/`). A worker holds no state between items and never connects to Materialize. An invocation is a pure function from a snapshot to an emission. Every read is a key in `current`; a read missing from the snapshot ends the attempt, the worker fetches it from the runtime at the same `read_at` (`Fetch`, `Values`), and runs the body again. Observables (`@observable`, called with `ctx.observe`, including model calls) are read-only external reads memoized by (observable, version, args). "Tool" is reserved for what a model calls (`mz_workflows.agents`, LangChain, OpenAI, MCP).
- **Effects** are declared with `ctx.maintain` (held while declared, undone or updated when no live case declares it) or `ctx.commit` (sent once, never taken back). `ctx.end` ends a case. These rules, plus ownership, seals, stays and keys, are defined in `formal/MODEL.md` and checked by `formal/spec/Model.tla` (TLC) and `formal/lean/Model.lean`. See "Engine rules" below for keeping them in step.
- **ddir** (`src/mz_workflows/ddir/`) is an alternative engine: the same decisions as a differential dataflow program (`engine.ddp`) on a `ddir_server`, in place of Materialize.
- **Agents** (`src/mz_workflows/agents/`, `mz_workflows.agents`): `Read`, `Observe`, `Maintain`, `Commit`, `Toolbox`, `Policy` and `run_agent` offer views, observables and actions to a model, built only on the public primitives (`ctx.rows`, `ctx.observe`, `ctx.maintain`, `ctx.commit`). Model adapters live in `agents/anthropic.py` and `agents/openai.py`, and integrations in `agents/langchain.py`, `agents/openai_agents.py` and `agents/mcp.py`, each an optional extra; the `examples/agents/` apps use them against a real model named by `MZ_WORKFLOWS_MODEL`.
- **Client** (`client.py`) is the application side: start, signal, cancel, respond to approvals.

Testing layers:
- `mz_workflows.testing_local` (`run_step`, `check_stable`): workflow code in memory, no engine.
- `mz_workflows.testing.Simulation`: the real engine and runtime on a scratch Materialize database, with observables and actions scripted.
- `tests/scenarios` run on both engines; `tests/engine` drives the engine SQL directly through `tests/engine/harness.py`, sharing one deployed engine per package and isolating tests with the `ns` prefix fixture.

Other directories:
- `examples/`: each is `app.py` (an `App`) plus `demo.py` (narrated, asserting scenarios). In `examples/workflows/` model observables are deterministic stand-ins, so no credentials are needed. `examples/agents/` demos need a real model (`MZ_WORKFLOWS_MODEL` plus its API key) and check invariants that hold whatever it decides; `tests/examples` skips them without one.
- `comparisons/`: the same scenarios in Temporal, Restate, DBOS, Inngest and mz-workflows. Follow the rules in `comparisons/README.md` (idiomatic, no handicapping, gaps marked).
- `PLAN.md`: phase history and open questions. Commit when a phase finishes.

## Engine rules

- Writes are inserts only. The engine never runs `UPDATE`. A change of state is a new row, and views derive the current state from the rows.
- Rows leave only through maintenance. For each kind of row that can go, a view defines the rows that may be deleted, and maintenance (`mz-workflows maintain`, or the runtime's maintenance timer) deletes those rows later. Nothing deletes rows outside that path.
- Keep the formal models in step with the implementation. A change to engine semantics updates `formal/MODEL.md`, `formal/spec/Model.tla` and `formal/lean/Model.lean` in the same change, and `formal/spec/check.sh` and `formal/lean/check.sh` must pass afterwards.

## Designing the user-facing SDK

We value a small number of primitives that compose well.

- Prefer a new use of an existing primitive over a new primitive. Add one only when something cannot be said with what is there.
- A primitive does one thing, and behaves the same wherever it is used. No flags that only acknowledge a behaviour, and no parameter that changes nothing at runtime.
- Safe behaviour is the default. With no extra arguments, nothing is sent, undone or widened that the author did not ask for, and a failure leaves standing what the case last decided. The less safe behaviour is opt-in, by an explicit argument or by code the author writes. Do not buy a smaller surface by making the unsafe path the default.
- An opt-in that gives a model or a caller more reach (choosing which object to act on, seeing an error's text) is a real argument, not an acknowledgment flag. A flag is an acknowledgment only when the behaviour would be the same without it.
- Put the safe default in the primitive, so that hand-written code gets it too, not only in the abstraction above it.
- Higher-level abstractions are welcome when they are built on the primitives: they add convenience, not new behaviour. A user should be able to drop down a level and write the same thing by hand. `mz_workflows.agents` (`Maintain`, `Commit`, `run_agent`) over `ctx.maintain`, `ctx.commit` and recorded observations is the model.
- If a higher-level abstraction is awkward to build, fix the primitive underneath rather than adding a special case on top.

## Writing conventions

- Comments and docstrings state contracts, not narration or history. No em-dashes, section banners, or §-citations. Docs teach usage.
- The `__all__` in `src/mz_workflows/sdk/__init__.py` is grouped by purpose, not sorted.
