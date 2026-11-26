# The endpoint and code versions

This page shows how to serve your workflow code from an endpoint, name its code version, and change code under cases that are waiting. It is for developers shipping workflows. Running the engine, the runtime and deploys is covered in [Operations](../operations/index.md).

Your code runs in an **endpoint**: an HTTP service that hosts workflow bodies, action bodies and observation bodies. It never connects to Materialize. The **runtime** reads the engine's views, calls your endpoint to run a body or an action, and writes the results back. See [How it works](../concepts/how-it-works.md).

## Build an endpoint

```python
from mz_agents import Endpoint, serve

ENDPOINT = Endpoint(
    [wf, fraud_review],
    actions=[refund, reverse, reship, send_email],
    observations=[track],
    views=[tickets, orders, payments, policy, signals],
    code_version="refunds-3",
)

if __name__ == "__main__":
    serve(ENDPOINT, port=8765)
```

- Every action, observation and view a workflow uses must be listed. Undo actions must be listed too.
- `code_version` names this build of the code. Every run records the code version it ran on, and the endpoint refuses invocations for any other version.
- `secret=` requires requests to carry `Authorization: Bearer <secret>`. Set it whenever the endpoint listens beyond localhost.

`Endpoint` checks the declarations when you build it and raises `UsageError` if a workflow does not have exactly one body, two views key one relation differently, an undo action is not served, two workflows share a name, or an annotation cannot be resolved. Errors surface at startup, not on the first request.

`serve(endpoint, *, host="127.0.0.1", port=8765)` runs it with uvicorn. `endpoint.app()` returns the ASGI app to host under a server of your choice. The CLI command `mz-agents serve module:ENDPOINT` does the same. See [Operations](../operations/index.md) for serving, deploying and running the runtime.

## What the endpoint serves

| Route | Purpose |
|---|---|
| `GET /manifest` | The declarations: workflows, views, actions, observations (`tools` on the wire), and the derived check, handler and undo workflows |
| `POST /invoke` | Runs one round of one case's body |
| `POST /tool` | Runs observation bodies |
| `POST /act` | Runs an action body |
| `GET /healthz` | Liveness |

The engine's tables and views are generated from the manifests of every code version served. A body runs as a pure function of the snapshot the runtime sends, so the same request always produces the same response.

## Change code safely

The engine keeps no history to version against. Another code version re-executes each case against the same keys and declares whatever its code declares:

- Observations whose name, version and arguments did not change, such as a model asked the same prompt, are read from the ledger.
- Sealed steps answer from their seals.
- Approval requests whose material did not change keep their answers and deadlines.
- What the new code stops declaring is withdrawn once its run is accepted, and undone if it was already confirmed.

That last point can reverse confirmed work. Preview a change before you move cases onto it:

```python
with Client(url) as client:
    plan = client.rollout("order_exception", "refunds-4", plan=True, endpoint="http://refunds-4:8765")
    print(plan)
```

The plan invokes the new version for every case the rollout would move, with the reads its latest run recorded, and writes nothing. It reports per case what the new code withdraws, newly declares, asks again, and would undo.

Applying a rollout refuses one that would undo a confirmed effect, raising `RolloutRefused` and writing nothing, unless you pass `force=True`:

```python
client.rollout("order_exception", "refunds-4", endpoint="http://refunds-4:8765")
```

`canary_percent=` moves only that share of cases, picked by case ID. `drain=True` leaves cases that have already run on the version they ran. See [`Client.rollout`](../reference/client.md#clientrollout) and, for the procedure, [Operations](../operations/index.md).

## Writing code that survives a change

- **Keep effect arguments stable.** An effect's ID hashes its arguments. Adding a field with a default keeps IDs, because identity leaves out defaults. Renaming or reformatting a field creates new effects and withdraws the old ones.
- **Keep prompts stable.** A changed prompt asks the model again.
- **Keep step and loop names stable.** A sealed step is found by its name and arguments.
- **Change `code_version` whenever behavior changes.** Two builds under one name cannot be told apart.

## A single endpoint

A runtime that serves a workflow at exactly one code version moves the workflow's cases to that version when it starts. So a single endpoint redeployed with changed code re-runs every live case on it, without a plan. Use a plan first whenever confirmed work could be reversed.

## Test a new version

A `Simulation` can serve a second code version beside the first with `sim.deploy(...)` and move cases with `sim.rollout(...)`. See [Testing workflows](testing.md#test-a-code-change).

## Related

- [How it works](../concepts/how-it-works.md)
- [Reference: `Endpoint`](../reference/endpoint.md), [`Client.rollout`](../reference/client.md#clientrollout)
