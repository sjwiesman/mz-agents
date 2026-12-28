# Working on mz-workflows

Read [README.md](README.md) for the supported API and [PLAN.md](PLAN.md) for the implementation checklist and test commands.

Write comments and docstrings in the present tense. Explain the current behavior, invariants and reasons for non-obvious choices. Keep implementation history and future plans in the design documents.

DDIR is the engine on `main`. The earlier SQL engine is on `sql-runtime`. Keep that branch separate and never merge it into `main`. Follow the [DDIR plan](docs/plans/2026-12-15-ddir-runtime.md). Use the vendored DDIR server. Write each DDP file as a walkthrough with examples, row shapes and invariants.

Keep policy and work selection in the dataflow. Materialize supplies indexed application inputs and publishes outputs. Append immutable engine facts. Only maintenance may delete. The runtime owns connections, snapshots, validation and admission. Workers are stateless Python functions running over the [wire protocol](docs/protocol.md).

Treat every suspected or confirmed bug as a gap in [simulation coverage](docs/simulation.md). Extend the workloads, generators, fault model or properties so the simulator can discover the whole class of failures, including variants we have never seen. Keep a reproducer for diagnosis. Do not write a test specific to the bug unless you can prove conclusively that simulation is the wrong way to test it. Document that proof and why the alternative is necessary. Difficulty, cost and a limitation of the current simulator are insufficient reasons.

Run engine tests one file at a time with `MZ_REQUIRED=1`. Every test drops its own scratch database. Regenerate wire bindings and golden fixtures after protocol changes. Update the [formal model](formal/MODEL.md), TLC and Lean with semantic changes. Run `formal/spec/check.sh` and `formal/lean/check.sh`. Inspect mutation verdicts. Before committing run `uv run ruff format .`, `uv run ty check`, `uv run ruff check .` and `git diff --check`.
