# Materialized workflow implementation

## DDIR branch

Follow the [DDIR runtime plan](docs/plans/2026-12-15-ddir-runtime.md) on `ddir-runtime` only. Never merge this branch into `main`. Use a separate checkout of [`a63416b`](https://github.com/sjwiesman/mz-agents/tree/a63416b7f4b2678349b2f11915764d234c78bd30) for SQL comparisons. Keep Materialize for application inputs and public outputs.

### Stage 0

[The resolver](src/mz_workflows/ddir/resolver.ddp) carries winning versions and values across epochs. Run `scripts/build_ddir.sh` and `uv run pytest -q tests/ddir/test_resolver.py`. The tests compare 100 epochs to a serial execution on one and four dataflow workers and hold a delayed read through an update and compaction.

### Stage 1

[The quote](tests/ddir/test_quote.py) runs on a real Materialize subscription, DDIR and two WebSocket workers. The test delays one fetch until a second worker has published a result using a newer price. The [README](README.md#where-ddir-differs-from-sql) tracks observable differences and feature coverage.

The [CLI test](tests/ddir/test_cli.py) runs install, run, serve and maintain in a fresh database. The only SQL in the runtime is the bridge. DDIR owns work selection and state. The [SQL engine tests](https://github.com/sjwiesman/mz-agents/tree/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine) and [benchmark scripts](https://github.com/sjwiesman/mz-agents/tree/a63416b7f4b2678349b2f11915764d234c78bd30/scripts) run from the SQL checkout. Port each feature's behavior tests to this branch as it becomes available.

## Reference material

The [SQL implementation notes](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/PLAN.md) describe SQL-specific tests and studies. The [formal model](formal/MODEL.md) defines the shared semantics. Run `formal/spec/check.sh` and `formal/lean/check.sh` after changes.
