# The endpoint and code versions

This page shows how to serve your workflow code from a worker, name its code version, and change code under cases that are waiting. It is for developers shipping workflows. Running the engine, the runtime and deploys is covered in [Operations](../operations/index.md).

Your code is listed in an **endpoint**: an `Endpoint` object that names the workflow bodies, action bodies and observable bodies of one code version. A **worker** is a process that serves the endpoint. It connects to the runtime, and never to Materialize. The **runtime** reads the engine's views, sends a worker each body or action to run, and writes the results back. See [How it works](../concepts/how-it-works.md).

## Build an endpoint

```python
from mz_workflows import Endpoint

ENDPOINT = Endpoint(
    [wf, fraud_review],
    actions=[refund, reverse, reship, send_email],
    observables=[track],
    views=[tickets, orders, payments, policy, signals],
    code_version="refunds-3",
)
```

- Every action, observable and view a workflow uses must be listed. Undo actions must be listed too.
- `code_version` names this version of the code. Every run records the code version it ran on, and a worker refuses work for any other version.

`Endpoint` checks the declarations when you build it and raises `UsageError` if a workflow does not have exactly one body, two views key one relation differently, an undo action is not served, two workflows share a name, or an annotation cannot be resolved. Errors surface at startup, not on the first request.

`mz-workflows serve module:ENDPOINT --runtime ws://127.0.0.1:8766` connects a worker serving the endpoint to the runtime listening there, and serves until interrupted. It connects again with a backoff whenever the runtime is away or refuses it, so it can start before the runtime does. The runtime's bearer token comes from `$MZ_WORKFLOWS_TOKEN`, and a runtime on another machine must be reached with `wss://`. From Python, [`serve(endpoint, runtime=...)`](../reference/endpoint.md#serve) does the same. See [Operations](../operations/index.md) for deploying, running the runtime and connecting workers to it.

## What a worker serves

A worker sends the endpoint's **manifest** when it connects: the declarations (workflows, views, actions, observables, and the derived check, handler and undo workflows), the `code_version`, and a `build` that identifies the code itself. The runtime then sends it three kinds of work:

| Item | Purpose |
|---|---|
| `Invoke` | Runs one case's body to an answer |
| `Observe` | Runs an observable body |
| `Act` | Runs an action body |

The engine's tables and views are generated from the manifests of every code version deployed. A body runs as a pure function of the snapshot the runtime sends, so the same invocation always produces the same answer.

## Deploy before you serve

The runtime admits a worker only when its manifest is deployed. `mz-workflows deploy module:ENDPOINT` records the manifest in the engine and creates the engine's views, and the runtime loads what is deployed when it starts:

```
mz-workflows deploy app:ENDPOINT
mz-workflows run
mz-workflows serve app:ENDPOINT --runtime ws://127.0.0.1:8766
```

`build` covers the bodies: it is `$MZ_WORKFLOWS_BUILD` when set, and otherwise a digest of your package's source files. So after any change to the code, deploy again and restart the runtime, even when `code_version` stays the same. Until then a worker running the changed code is refused with `not deployed: deploy first`, and keeps retrying until the deploy admits it. In development, `mz-workflows dev module:ENDPOINT` does all three steps in one process.

## Change code safely

The engine keeps no history to version against. Another code version re-executes each case against the same keys and declares whatever its code declares:

- Observations whose observable, version and arguments did not change, such as a model asked the same prompt, are read from the ledger.
- Sealed steps answer from their seals.
- Approval requests whose material did not change keep their answers and deadlines.
- What the new code stops declaring is withdrawn once its run is accepted, and undone if it was already confirmed.

That last point can reverse confirmed work. Preview a change before you move cases onto it:

```python
with Client(url) as client:
    plan = client.rollout("order_exception", "refunds-4", plan=True, endpoint="app_v4:ENDPOINT")
    print(plan)
```

`endpoint` is the new code: its `Endpoint` object, or where to import it from as `"module:attr"`. It must be the build deployed as that version. The plan runs the new bodies in the calling process for every case the rollout would move, with the reads its latest run recorded, and writes nothing. It reports per case what the new code withdraws, newly declares, asks again, and would undo.

Applying a rollout refuses one that would undo a confirmed effect, raising `RolloutRefused` and writing nothing, unless you pass `force=True`:

```python
client.rollout("order_exception", "refunds-4", endpoint="app_v4:ENDPOINT")
```

`canary_percent=` moves only that share of cases, picked by case ID. `drain=True` leaves cases that have already run on the version they ran. See [`Client.rollout`](../reference/client.md#clientrollout) and, for the procedure, [Operations](../operations/index.md).

## Writing code that survives a change

- **Keep effect arguments stable.** An effect's ID hashes its arguments. Adding a field with a default keeps IDs, because identity leaves out defaults. Renaming or reformatting a field creates new effects and withdraws the old ones.
- **Keep prompts stable.** A changed prompt asks the model again.
- **Keep step and loop names stable.** A sealed step is found by its name and arguments.
- **Change `code_version` whenever behavior changes.** Cases move between code versions, not between builds: a new build deployed under the same name takes the old one's place, and no case re-runs because of it.

## A single version

A runtime that serves a workflow at exactly one code version moves the workflow's cases to that version when it starts. So replacing the one deployed version with a new `code_version` (`mz-workflows deploy --replace`, or `mz-workflows dev`) re-runs every live case on it, without a plan. Use a plan first whenever confirmed work could be reversed.

## Test a new version

A `Simulation` can serve a second code version beside the first with `sim.deploy(...)` and move cases with `sim.rollout(...)`. See [Testing workflows](testing.md#test-a-code-change).

## Related

- [How it works](../concepts/how-it-works.md)
- [Reference: `Endpoint`](../reference/endpoint.md), [`Client.rollout`](../reference/client.md#clientrollout)
