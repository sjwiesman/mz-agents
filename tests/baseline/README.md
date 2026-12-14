# Keyed certification comparator

This directory retains the earlier coordination protocol and its specific tests for comparison with the native timestamp resolver. The package and CLI ship only the engine in [src](../../src/mz_workflows/runtime). Both use the same proof verifier and WebSocket contract. [Fixture actions](../reference/actions.py) preserve the owner-scoped keys and operation-shaped provider inputs used by comparative traces. The public SDK exposes the shared resource API.

Use `uv run python -m scripts.occ_bench` for competing runtimes and `uv run pytest tests/baseline/test_certification.py` for the keyed interleavings. Run database suites one file at a time. Other experiments here concern retry, unknown delivery outcomes, recovery, and maintenance exclusion. Those guarantees apply only to this comparator. Use a fresh database for each experiment.
