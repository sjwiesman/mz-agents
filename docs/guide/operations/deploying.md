# Deploying

This page covers installing the engine's SQL into Materialize, running the runtime and workers, and moving running cases to a new version of your code. It assumes you have done the [setup](setup.md).

## The order of a first deploy

1. Create the relations your workflows read (see [source data](setup.md#source-data-and-cdc)).
2. Deploy the engine from your app's manifest.
3. Start the runtime.
4. Start the workers.

```
export MZ_URL=postgresql://agents_runtime@mz.example.com:6875/materialize
export MZ_WORKFLOWS_TOKEN=...

mz-workflows deploy examples.workflows.refunds.app:APP
mz-workflows run --listen 0.0.0.0:8766 --tls-cert runtime.crt --tls-key runtime.key
mz-workflows serve examples.workflows.refunds.app:APP --runtime wss://runtime.example.com:8766
```

Only step 2 must come before step 3: a runtime refuses to start on a schema with no engine. Workers may start at any time. A worker that finds no runtime, or whose code is not deployed yet, keeps connecting again with a backoff until it is admitted.

## Installing the engine

The engine is SQL generated from the *manifests* of your apps. A manifest is the JSON description of one code version: its `code_version` and `build`, its workflows, the relations they read, its actions with their settle windows, budgets and undos, its observables, and the derived check and undo workflows.

`mz-workflows deploy TARGET...` installs or updates the engine in the engine schema. Each `TARGET` is `module:APP`, which imports your code and takes its manifest, or the path of a manifest JSON file.

- It creates the schema and every engine table that is missing. It never drops a table, so state survives every deploy.
- It records the manifests in the engine. The manifests deployed now are the *deployed set*.
- It drops every view in the engine schema and creates them again from the deployed set.

A deploy adds the code versions it is given to the deployed set, and a manifest takes the place of the one already deployed for the same `code_version`. So deploying a new version leaves the old one deployed beside it. With `--replace`, the deployed set becomes exactly the manifests given. The generated views cover the union of what the deployed manifests declare.

```
mz-workflows deploy app_v3:APP
mz-workflows deploy --replace app_v3:APP
```

The first adds `refunds-3` beside what is deployed. The second leaves `refunds-3` as the only version.

The deployed set is also what the runtime admits. A worker sends its manifest when it connects, and the runtime admits it only when that exact manifest is deployed. The manifest's `build` identifies the code itself, bodies included: it is `MZ_WORKFLOWS_BUILD` when that is set, for example to a git SHA or an image digest, and otherwise a digest of the source files of your package. A changed body therefore needs a deploy before workers running it are admitted, even when no declaration and no `code_version` changed. Set `MZ_WORKFLOWS_BUILD` to the same value wherever the manifest is computed: where you deploy and where the workers run.

`SELECT code_version, hash FROM agents.deployed` lists the deployed set.

### Upgrading mz-workflows

mz-workflows is beta software, and a new release of it may change what the engine tables hold. Nothing migrates them, and a deploy does not check whether they were written by another release. Before you deploy with a new release of mz-workflows, stop the runtime, run `mz-workflows reset --yes`, and deploy again. With the ddir engine, remove the write-ahead log as well. A reset drops every case and its state, so upgrade only where that state can be lost.

### Deploying from CI

`mz-workflows manifest` writes a manifest to a file, so the host that deploys does not need to import your code:

```
mz-workflows manifest app_v3:APP --out refunds-3.json
mz-workflows deploy refunds-3.json
```

To review the SQL first, or to apply it with your own migration tooling, print it:

```
mz-workflows sql --part tables refunds-3.json > tables.sql
mz-workflows sql --part views refunds-3.json > views.sql
mz-workflows sql --part maintenance refunds-3.json > maintenance.sql
```

`sql` generates from exactly the targets it is given, so pass every version of the deployed set.

### Restart the runtime after a deploy

Dropping a view ends every `SUBSCRIBE` on it, and the runtime reads the deployed set only when it starts. Restart the runtime after every `deploy` and every `retire`. After a deploy, Materialize rebuilds the state of every view from the tables (*hydration*). Reads wait until hydration is done, so the runtime starts acting only once it completes. The more live cases there are, the longer it takes.

Workers need no restart. Their connections close with the runtime, and they connect again by themselves.

### Retiring a code version

`mz-workflows retire CODE_VERSION` removes a version from the deployed set. It is refused while a rollout names the version, an open case is assigned to it, or an effect in flight or an open observation recorded it, and the error counts each. `SELECT what, ref FROM agents.version_uses WHERE code_version = 'refunds-2'` lists them.

`--force` retires the version anyway and undoes nothing. Its cases park: they do not run, and what they maintain stays held, until a rollout moves them to a deployed version.

## Running the runtime

```
mz-workflows run --listen 0.0.0.0:8766 --tls-cert runtime.crt --tls-key runtime.key
```

The runtime takes no list of apps. It serves the deployed set, and listens for the workers of those versions. [Connecting workers to the runtime](setup.md#connecting-workers-to-the-runtime) covers `--listen`, the token and TLS.

On start the runtime:

1. Reads the deployed set, and exits with an error if no engine is deployed in the schema.
2. Starts listening for workers.
3. Moves the rollout of each workflow that exactly one deployed version serves to that version (see [the single-version shortcut](#the-single-version-shortcut)).
4. Starts its loops and the sweep, and logs `runtime started` with the deployed code versions once every subscription has its first snapshot.
5. Resumes the effects a previous runtime left `attempting`, beside the loops.

Run it under a supervisor that guarantees [one runtime at a time](setup.md#one-runtime-at-a-time). When a loop fails, the runtime stops and exits with the error. Let the supervisor restart it. A restart is safe at any moment.

## Running workers

```
mz-workflows serve examples.workflows.refunds.app:APP --runtime wss://runtime.example.com:8766
```

`module:APP` names a module importable from the working directory and the `App` object in it. The command starts worker processes, by default one per core. Each imports your code, connects to the runtime with its own connection, sends its manifest, and serves whatever the runtime sends it on that connection. It reads the token from `MZ_WORKFLOWS_TOKEN` or `--token`.

A worker is stateless and listens on no port, so there is nothing to put behind a load balancer and no health check route. Supervise the `serve` process instead; it supervises its workers:

- **Refused or disconnected, a worker retries.** A worker that cannot connect, is refused, or loses its connection connects again after a backoff that doubles up to 30 seconds. Start order does not matter.
- **A worker that exits is started again.** Its connection's work goes to the other workers meanwhile, as when a worker dies (below). The delay before a restart doubles, up to 30 seconds, while a worker keeps exiting soon after it starts.
- **`SIGTERM` drains.** Every worker tells the runtime to send it nothing new, answers the work it has, and exits; then `serve` exits. Give it time to finish before your supervisor kills it. A second `SIGTERM` kills the workers at once.
- **A hung body ends its worker.** A body still running long after its deadline cannot be stopped from outside, so the worker closes its connection and exits with status 70, and `serve` starts it again. A synchronous observation can keep running in its thread after a timeout. The watchdog tracks that thread across reconnects until it finishes.
- **An app that cannot be imported stops `serve`** with status 78, since starting the worker again would not help.

### Scaling

All workers of one code version form a pool, and any of them can take any item of that version. The runtime schedules: each worker declares how many invocations, observations and actions it takes at once (see [worker settings](setup.md#app-and-worker-settings)), and the runtime never sends a worker more than that. For more throughput, run `serve` on more hosts with the same code. Every connection is equal, whether its worker shares a host with others or not.

**One process per core.** Python runs one thread of a process at a time, so a worker runs workflow bodies one after another on one core. `serve --workers auto`, the default, starts one worker per core the process may use: the CPU affinity, capped by the cgroup v2 quota in `/sys/fs/cgroup/cpu.max`, rounded up. A container limited to 2 CPUs on a 64-core host starts 2 workers, not 64. Pass `--workers N` to choose the number yourself.

**Memory is the likely limit.** Workers share nothing: each imports your code, its libraries and model SDKs, and holds its own clients. That is often hundreds of MB per worker, so size the container's memory for the number of workers, or lower `--workers` until they fit.

**The switch interval.** Each worker sets Python's thread switch interval (`sys.setswitchinterval`) to 0.25 ms, against Python's default of 5 ms, so the thread that holds the connection gets the interpreter back quickly from a body using the CPU. Without it, every message a busy worker sends or receives waits about 20 ms. The setting is for the whole process, so it applies to threads your own code starts too, at a cost of about 3% of body throughput. Change it with `--switch-interval`, or the `switch_interval` argument of `serve` in Python.

### When no worker is connected

Keep workers of a code version running as long as any case is assigned to that version. While no worker of a version is connected, its work waits: its cases are not invoked, its observations spend no retry attempts, and its effects are not reserved or attempted. Nothing fails. When a worker returns, the engine decides afresh, so an effect that stopped being wanted in the meantime is never sent. The runtime logs `code version X has no worker: its work waits`. See [the runbook](runbooks.md#work-is-waiting-for-a-worker).

### When a worker dies

A worker that crashes or is killed leaves the items it was running without an answer:

- An invocation is sent again to another worker. Nothing was recorded.
- An observation is sent again. The loss counts as one of its attempts.
- An action that was handed to the worker may have run. An effect of an `Idempotent` action is sent again with the same idempotency key, on another worker, while its `ttl` window is open. Any other effect becomes `unknown`, for an operator to [decide](unknown-effects.md).

An item that was in flight on three connections in a row when each crashed is treated as *poison*: the runtime stops sending it and logs an error. See [the runbook](runbooks.md#a-worker-died-mid-action).

### Models

A workflow asks a model through a [observable](../programming/observables.md#call-a-model) whose body calls it, so models run in the worker process. Give the workers the model's credentials, for example `ANTHROPIC_API_KEY`. The runtime needs none.

An observable's `version` is part of every recorded call's identity. When you change the model or its settings, bump the version: the recorded answers no longer match, and bodies call the model again the next time they run. A rollout plan counts these calls as `observations asked again`.

## Rolling out a new code version

A code version is the `code_version` of an `App`. Each case is assigned a version by the `rollout` table, and every run records its version as one of its reads. Changing a workflow's rollout therefore re-runs each affected case on the other version, like any other change to something a run read.

The engine keeps no history of a case to replay, so nothing about the old code is version-locked. The new code runs from the top against the same data and declares whatever it declares:

- Observations whose observable, version and arguments did not change, such as a model asked the same prompt, are answered from the recorded ledger.
- Sealed steps answer from their seals.
- Approval requests whose material did not change keep their answers and deadlines.
- A maintained effect the new code no longer declares is withdrawn if it was not sent, and undone if it confirmed, by the ordinary rule for `ctx.maintain`. A maintained effect the new code declares with other args is updated.
- A committed effect stays, whatever the new code declares. A commit the new code declares again with other args sends nothing and records a [notice](observability.md#effects).

The first point can reverse confirmed work, so a rollout is previewed first.

### Procedure

1. **Deploy the new version.** This adds it to the deployed set beside the old one.

   ```
   mz-workflows deploy app_v3:APP
   ```

2. **Restart the runtime.** It loads both versions. The old version's workers connect again and its cases carry on.
3. **Start workers of the new version.**

   ```
   mz-workflows serve app_v3:APP --runtime wss://runtime.example.com:8766
   ```

   No case runs on them yet: every case keeps the version its workflow's rollout assigns.

4. **Plan.** The plan imports the new code and runs its bodies in the CLI's own process, for every case the rollout would move, with the reads its latest run recorded. It writes nothing and sends nothing to a worker. `--app` is the import target of the new code, and it must be the build that is deployed as that version.

   ```
   mz-workflows rollout plan order_exception --to refunds-3 --app app_v3:APP
   ```

   It reports, per case, what the new code withdraws, newly declares, asks again, and would undo. Read the count `confirmed effects undone` first. Each is a maintained effect in the world that the rollout would reverse.

   The plan follows each case only as far as recorded answers take it. Where the new code asks an observation or an approval that has no answer yet, such as a model turn whose prompt changed, the dry run stops there, and what the case would declare after that answer is not previewed. The engine keeps the actions equal to the latest decision only within the limits of [what the model does not guarantee](../../../formal/MODEL.md#11-what-the-model-does-not-guarantee).

5. **Apply, optionally to a canary first.**

   ```
   mz-workflows rollout apply order_exception --to refunds-3 --app app_v3:APP --canary 10
   ```

   `--canary 10` moves 10 percent of cases, picked by case ID. Watch them with the [operator views](observability.md), then apply without `--canary` to move the rest. `apply` plans first and refuses, writing nothing, when the plan would undo a confirmed effect. `--force` applies anyway, without a plan.

6. **Retire the old version** once nothing names it: stop its workers, run `mz-workflows retire refunds-2`, and restart the runtime. `retire` refuses while a case, a rollout, an effect in flight or an open observation still names the version, so it is safe to try.

With `--drain`, cases that have already run keep their version, and only new cases take the new one. Use it when you do not want live cases to re-execute at all. The old version's workers must then keep running until its cases end. A case that never ends, such as one per subscription, keeps the old version in service for as long as its row stays, so plan a rollout without `--drain` for those.

From Python, `Client.rollout(workflow, to, plan=True, app=...)` returns the same `RolloutPlan`, and `plan=False` applies it, raising `RolloutRefused` when it would undo confirmed work. `app` is the `App` object of the new code, or its import target as `"module:attr"`.

```python
from mz_workflows.client import Client

with Client(MZ_URL) as client:
    plan = client.rollout("order_exception", "refunds-3", plan=True, app="app_v3:APP")
    print(plan)
    if plan.confirmed_effects_undone == 0:
        client.rollout("order_exception", "refunds-3", app="app_v3:APP")
```

### Derived cases

Undo cases (`undo:<action>`) and check cases (`hold:<action>`) run the version of the workflow they act for. You do not roll them out separately.

### The single-version shortcut

When exactly one deployed version serves a workflow, the runtime moves that workflow's rollout to that version on start. Replacing the one version with a new `code_version` (`mz-workflows deploy --replace`) and restarting the runtime therefore re-runs every live case on the new code, with no plan and no refusal. That is convenient in development, and it is what `mz-workflows dev` does. It is risky in production. In production, deploy the new version beside the old one and use `rollout plan` and `rollout apply`.

## Deploying action changes

Action bodies run on the workers, so a fix to an action ships with your code: deploy the new build, restart the runtime, and restart the workers on it. A fix to an action body alone can keep its `code_version`, and the deploy then replaces that version's manifest. Two things deserve care:

- **Classify exceptions.** An action body that raises an exception it does not classify as `RetryableError`, `PermanentError`, or a type in `permanent=` or `retryable=` makes the effect `unknown`, because the engine cannot tell whether the request was sent. A bug in a new action build can make many effects `unknown`. See [the runbook](runbooks.md#a-bad-action-deploy-made-many-effects-unknown).
- **Pause before risky changes.** `Client.pause(action="payments.refund")` holds new effects of an action at the gate until `Client.resume`. Bodies keep running, and effects already being sent are not affected.
