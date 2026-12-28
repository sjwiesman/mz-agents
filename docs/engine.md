# How the engine works

The engine is one dataflow program in [DDIR](../vendor/README.md). Materialize sends it the rows of the application, and workers send it what they computed. It decides what runs next and what counts.

## When things happen

**How time advances.** The [bridge](../packages/runtime/src/mz_workflows_runtime/bridge.py) sends application changes at their Materialize timestamps. `SUBSCRIBE WITH (PROGRESS)` advances the DDIR frontier even on idle inputs. A single advance can close many milliseconds. For example, when progress jumps from 1000 to 2001, a [timer](../packages/runtime/src/mz_workflows_runtime/ddp/program/graph.ddp) due at 1500 can assign an available worker at 1500. The worker keeps that pin even if its first fetch arrives after 2000. A reply must wait for a fresh closed cut. This can add latency when subscription progress is infrequent. See [the timing rules](../formal/MODEL.md#native-source-time).

**Example.** A quote waits for a worker at epoch 10. West costs $4 when a worker takes it at 12. West rises to $5 at 13. Even a fetch sent after that change reads $4 at 12. The $12 quote for three boxes can win its write but fails the live evidence check. The next invocation publishes $15. [Run this scenario](../tests/ddir/test_quote.py) with `MZ_REQUIRED=1 uv run pytest -q tests/ddir/test_quote.py`.

## Read the dataflow

Start with the [shared types](../packages/runtime/src/mz_workflows_runtime/ddp/types.ddp). An `Owner` identifies a workflow and its driver key. A `NodeKey` adds the question that the owner asked. A worker receives an `AssignmentId` that pairs its slot with the epoch when it took the job. The [runtime](../packages/runtime/src/mz_workflows_runtime/engine.py) keeps the rules below installed as one program. For a wait with multiple members, a [temporary query](ddir-ephemeral-queries.md) joins those positions to the same receipt index at the assignment timestamp.

1. [Check source revisions](../packages/runtime/src/mz_workflows_runtime/ddp/program/resolver.ddp) and [identify ready rows](../packages/runtime/src/mz_workflows_runtime/ddp/program/inputs.ddp).
2. [Reconcile stock](../packages/runtime/src/mz_workflows_runtime/ddp/program/samples.ddp) and [bind permanent decisions](../packages/runtime/src/mz_workflows_runtime/ddp/program/admission.ddp).
3. [Attach nodes](../packages/runtime/src/mz_workflows_runtime/ddp/program/nodes.ddp), [compare receipts](../packages/runtime/src/mz_workflows_runtime/ddp/program/receipts.ddp) and [find the first stale read](../packages/runtime/src/mz_workflows_runtime/ddp/program/graph.ddp).
4. [Find authorized operations](../packages/runtime/src/mz_workflows_runtime/ddp/program/providers.ddp), [apply local changes](../packages/runtime/src/mz_workflows_runtime/ddp/program/allocations.ddp), [decide which calls can start](../packages/runtime/src/mz_workflows_runtime/ddp/program/calls.ddp) and [say why the rest wait](../packages/runtime/src/mz_workflows_runtime/ddp/program/waiting.ddp). All of them read [one set of balances](../packages/runtime/src/mz_workflows_runtime/ddp/program/ledger.ddp).
5. [Assign free workers](../packages/runtime/src/mz_workflows_runtime/ddp/program/assignment.ddp). The [intake](../packages/runtime/src/mz_workflows_runtime/ddp/program/intake.ddp) stages facts until a fenced finish. [Dispatch](../packages/runtime/src/mz_workflows_runtime/ddp/program/dispatch.ddp) emits evaluation, service and delivery commands.

To trace a read, follow the `read` input from [the worker relay](../packages/runtime/src/mz_workflows_runtime/stream.py) through `intake.ddp`. The relay sends a tuple in `ReadInput` field order. Once [validation](../packages/runtime/src/mz_workflows_runtime/ddp/program/validation.ddp) accepts the reply, `wire_evidence` carries the read into `nodes.ddp`. The dataflow turns it into `Present`, `Missing` or `Blocked`. In `graph.ddp`, `same_absence` matches only a saved `Missing` read whose key remains unoccupied. A JSON `null` is a present value.

A [collection function](../packages/runtime/src/mz_workflows_runtime/ddp/functions/) names a calculation inside this program. For example, [`decide`](../packages/runtime/src/mz_workflows_runtime/ddp/functions/decide.ddp) works out who goes ahead when several requests share the same balances. A [small caller](../tests/ddir/functions/ddp/ledger.ddp) gives it a ledger of its own, so [the test](../tests/ddir/functions/test_ledger.py) can compare every cut with a serial interpreter without running a workflow.

When changing these types, preserve field order at the Python boundary and check variant order wherever `min` chooses a winner. To check the [Python field order and planner round trips](../tests/ddir/test_program.py), build the planner alongside the debug server and run the tests.

```sh
cargo build --locked --manifest-path vendor/differential-dataflow/Cargo.toml -p interactive --bin ddir-plan
uv run pytest -q tests/ddir/functions tests/ddir/test_program.py
```
