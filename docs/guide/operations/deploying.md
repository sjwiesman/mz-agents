# Deploying

This page covers installing the engine's SQL into Materialize, running endpoints and the runtime, and moving running cases to a new version of your code. It assumes you have done the [setup](setup.md).

## The order of a first deploy

1. Create the relations your workflows read (see [source data](setup.md#source-data-and-cdc)).
2. Start the endpoints.
3. Install the engine from the endpoints' manifests.
4. Start the runtime.

```
export MZ_URL=postgresql://agents_runtime@mz.example.com:6875/materialize
export MZ_WORKFLOWS_SECRET=...

mz-workflows serve examples.workflows.refunds.app:ENDPOINT --host 0.0.0.0 --port 8765
mz-workflows deploy http://refunds-1:8765
mz-workflows run --endpoint http://refunds-1:8765
```

`mz-workflows run --deploy` combines steps 3 and 4: it deploys from the manifests of the endpoints it was given, then starts the loops.

## Installing the engine

The engine is SQL generated from the *manifests* of your endpoints. A manifest is the JSON description of an endpoint's declarations: its workflows, the relations they read, its actions with their settle windows, budgets and undos, its observables, and the derived check and undo workflows. Fetch one from `GET /manifest`, or save it to a file.

`mz-workflows deploy MANIFEST...` installs or updates the engine in the engine schema:

- It creates the schema and every engine table that is missing. It never drops a table, so state survives every deploy.
- It drops every view in the engine schema and creates them again from the manifests.

Pass every manifest the runtime will serve, all code versions included. The generated views cover the union of what they declare, and a workflow, action or relation that is missing from the manifests is missing from the views.

```
mz-workflows deploy http://refunds-1:8765 http://refunds-2:8765
```

To review the SQL first, or to apply it with your own migration observable, print it:

```
mz-workflows sql --part tables http://refunds-1:8765 > tables.sql
mz-workflows sql --part views http://refunds-1:8765 > views.sql
mz-workflows sql --part maintenance http://refunds-1:8765 > maintenance.sql
```

### Deploy with the runtime stopped

Dropping a view ends every `SUBSCRIBE` on it, so the runtime's loops end too. Stop the runtime, deploy, then start it again. After a deploy, Materialize rebuilds the state of every view from the tables (*hydration*). Reads wait until hydration is done, so the runtime starts acting only once it completes. The more live cases there are, the longer it takes.

Deploy only when the manifests change in a way the views care about: a new workflow, action or relation, a changed settle window, budget, undo or conflict policy. A change to the body of a workflow needs no deploy. It needs a new code version and a rollout.

## Running endpoints

```
mz-workflows serve examples.workflows.refunds.app:ENDPOINT --host 0.0.0.0 --port 8765
```

`module:ENDPOINT` names a module importable from the working directory and the `Endpoint` object in it. The endpoint reads `MZ_WORKFLOWS_SECRET` from the environment and then requires it as a bearer token.

An endpoint is stateless. Run several replicas of one code version behind a load balancer if you need to, and point the runtime at the load balancer's URL. Use `GET /healthz` for health checks.

Keep the endpoint for a code version running as long as any case is assigned to that version. A case whose version has no endpoint cannot run, and waits until one appears.

## Running the runtime

```
mz-workflows run --endpoint http://refunds-1:8765 --endpoint http://fraud-1:8770
```

On start the runtime:

1. Sets strict serializable isolation on its connections, and refuses to start if that fails.
2. Fetches every endpoint's manifest.
3. Deploys, if `--deploy` was given.
4. Moves the rollout of each workflow that exactly one endpoint serves to that endpoint's version (see [the single-endpoint shortcut](#the-single-endpoint-shortcut)).
5. Starts its loops and the sweep, and logs `runtime started` once every subscription has its first snapshot.

The runtime serves only the endpoints given at start. To add or remove an endpoint, restart it.

Run it under a supervisor that guarantees [one runtime at a time](setup.md#one-runtime-at-a-time). When a loop fails, the runtime stops and exits with the error. Let the supervisor restart it. A restart is safe at any moment.

### Models

A workflow asks a model through a [observable](../programming/observables.md#call-a-model) whose body calls it, so models run in the endpoint process. Give the endpoints the model's credentials, for example `ANTHROPIC_API_KEY`. The runtime needs none.

An observable's `version` is part of every recorded call's identity. When you change the model or its settings, bump the version: the recorded answers no longer match, and bodies call the model again the next time they run. A rollout plan counts these calls as `observations asked again`.

## Rolling out a new code version

A code version is the `code_version` of an endpoint. Each case is assigned a version by the `rollout` table, and every run records its version as one of its reads. Changing a workflow's rollout therefore re-runs each affected case on the other version, like any other change to something a run read.

The engine keeps no history of a case to replay, so nothing about the old code is version-locked. The new code runs from the top against the same data and declares whatever it declares:

- Observations whose observable, version and arguments did not change, such as a model asked the same prompt, are answered from the recorded ledger.
- Sealed steps answer from their seals.
- Approval requests whose material did not change keep their answers and deadlines.
- A maintained effect the new code no longer declares is withdrawn if it was not sent, and undone if it confirmed, by the ordinary rule for `ctx.maintain`. A maintained effect the new code declares with other args is updated.
- A committed effect stays, whatever the new code declares. A commit the new code declares again with other args sends nothing and records a [notice](observability.md#effects).

The first point can reverse confirmed work, so a rollout is previewed first.

### Procedure

1. **Serve the new version beside the old one.** Start an endpoint with the new `code_version`. Both endpoints serve the workflow.
2. **Deploy if the manifests changed.** Stop the runtime, run `mz-workflows deploy` with the manifests of both versions, then go on.
3. **Restart the runtime with both endpoints.**

   ```
   mz-workflows run --endpoint http://refunds-2:8765 --endpoint http://refunds-3:8765
   ```

4. **Plan.** The plan invokes the new endpoint for every case the rollout would move, with the reads its latest run recorded, and writes nothing.

   ```
   mz-workflows rollout plan order_exception --to refunds-3 --endpoint http://refunds-3:8765
   ```

   It reports, per case, what the new code withdraws, newly declares, asks again, and would undo. Read the count `confirmed effects undone` first. Each is a maintained effect in the world that the rollout would reverse.

   The plan follows each case only as far as recorded answers take it. Where the new code asks an observation or an approval that has no answer yet, such as a model turn whose prompt changed, the dry run stops there, and what the case would declare after that answer is not previewed. The engine keeps the actions equal to the latest decision only within the limits of [what the model does not guarantee](../../../formal/MODEL.md#11-what-the-model-does-not-guarantee).

5. **Apply, optionally to a canary first.**

   ```
   mz-workflows rollout apply order_exception --to refunds-3 --endpoint http://refunds-3:8765 --canary 10
   ```

   `--canary 10` moves 10 percent of cases, picked by case ID. Watch them with the [operator views](observability.md), then apply without `--canary` to move the rest. `apply` plans first and refuses, writing nothing, when the plan would undo a confirmed effect. `--force` applies anyway, without a plan.

6. **Retire the old endpoint** once no live case is assigned to the old version.

With `--drain`, cases that have already run keep their version, and only new cases take the new one. Use it when you do not want live cases to re-execute at all. The old endpoint must then serve until its cases end. A case that never ends, such as one per subscription, keeps the old endpoint in service for as long as its row stays, so plan a rollout without `--drain` for those.

From Python, `Client.rollout(workflow, to, plan=True, endpoint=...)` returns the same `RolloutPlan`, and `plan=False` applies it, raising `RolloutRefused` when it would undo confirmed work.

```python
from mz_workflows.client import Client

with Client(MZ_URL) as client:
    plan = client.rollout("order_exception", "refunds-3", plan=True, endpoint="http://refunds-3:8765")
    print(plan)
    if plan.confirmed_effects_undone == 0:
        client.rollout("order_exception", "refunds-3", endpoint="http://refunds-3:8765")
```

### Derived cases

Undo cases (`undo:<action>`) and check cases (`hold:<action>`) run the version of the workflow they act for. You do not roll them out separately.

### The single-endpoint shortcut

When exactly one endpoint serves a workflow, the runtime moves that workflow's rollout to the endpoint's version on start. Replacing the endpoint with a new build under a new `code_version` and restarting the runtime therefore re-runs every live case on the new code, with no plan and no refusal. That is convenient in development and risky in production. In production, serve the new version beside the old one and use `rollout plan` and `rollout apply`.

## Deploying action changes

Action bodies run on the endpoint, so a fix to an action ships with its endpoint. Two things deserve care:

- **Classify exceptions.** An action body that raises an exception it does not classify as `RetryableError`, `PermanentError`, or a type in `permanent=` or `retryable=` makes the effect `unknown`, because the engine cannot tell whether the request was sent. A bug in a new action build can make many effects `unknown`. See [the runbook](runbooks.md#a-bad-action-deploy-made-many-effects-unknown).
- **Pause before risky changes.** `Client.pause(action="payments.refund")` holds new effects of an action at the gate until `Client.resume`. Bodies keep running, and effects already being sent are not affected.
