# Working on mz-workflows

Read [README.md](README.md) for the supported API and [PLAN.md](PLAN.md) for the implementation checklist and test commands.

Write comments and docstrings in the present tense. Explain the current behavior, invariants and reasons for non-obvious choices. Keep implementation history and future plans in the design documents.

Keep policy and work selection in static indexed SQL. Generate only the input projection. Append immutable engine facts. Only maintenance may delete. The runtime owns connections, snapshots, validation and admission. Workers are stateless Python functions running over the [wire protocol](docs/protocol.md).

Run engine tests one file at a time with `MZ_REQUIRED=1`. Every test drops its own scratch database. Regenerate wire bindings and golden fixtures after protocol changes. Update the [formal model](formal/MODEL.md), TLC and Lean with semantic changes. Run `formal/spec/check.sh` and `formal/lean/check.sh`. Inspect mutation verdicts. Before committing run `uv run ruff format .`, `uv run ty check`, `uv run ruff check .` and `git diff --check`.
