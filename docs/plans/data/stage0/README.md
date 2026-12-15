# Stage 0 span experiment

Materialize v26.47.0, local Docker, quickstart cluster. [Test and fixture generator](../../../../tests/engine/test_span_cost.py) · [Static SQL](../../../../tests/reference/graph.sql) · [Retention](../../../../tests/reference/retention.sql)

Reproduce from the repository root with an available local Materialize.

```sh
MZ_REQUIRED=1 MZ_STAGE0_REPORT=docs/plans/data/stage0 uv run pytest -q tests/engine/test_span_cost.py
```

| Transitions and plans | Membership changes on suspension | Invalidations on passive edit | Membership changes at convergence | Holds removed on early stop |
| ---: | ---: | ---: | ---: | ---: |
| [64](spans-64.json) | 0 | 6 | 14 | 63 |
| [256](spans-256.json) | 0 | 8 | 18 | 255 |
| [1,024](spans-1024.json) | 0 | 10 | 22 | 1,023 |

The test builds spans of widths 1, 1, 2, 4 and so on. A wait at position zero adds two retained proofs, the open leaf and its enclosing call. The accepted graph keeps its holds. Editing a leaf in the passive suffix invalidates the path to the old root and requests no work there. On resumption the changed leaf returns the same state. The selected path is copied and accepted. Every replaced member counts twice, once for removal and once for addition. No hold changes at convergence.

The [earlier experiment](../../2026-12-12-materialize-rewrite.md#the-loop-cost-contract) attached a role to each member. It relabeled 127, 511 and 2,047 blocks respectively. Here accepted membership and storage reachability have separate roots. Counts are set differences between stable snapshots of indexed views. The meter reads entire views for measurement only. The SQL proofs come from scripted traces. Retirement candidates assume no concurrent pins, operation references or unrecorded batches.

These measurements support the logical layout. They cannot rule out transient retractions or internal scans during recursive maintenance. The four parameterized plans cover point lookups. Measure actual dataflow work, memory and wire traffic in stages 4 and 5 before claiming an end-to-end bound.
