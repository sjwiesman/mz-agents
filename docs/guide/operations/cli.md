# The CLI

This page documents every `mz-workflows` command, for operators and for developers running the engine locally. Each command that connects to Materialize takes `--url` (default `$MZ_URL`) and `--schema` (default `agents`).

| Command | Does |
|---|---|
| [`manifest`](#mz-workflows-manifest) | Print the manifest of an app as JSON. |
| [`sql`](#mz-workflows-sql) | Print the engine SQL for a set of manifests. |
| [`deploy`](#mz-workflows-deploy) | Create or update the engine in Materialize, adding code versions to those deployed. |
| [`retire`](#mz-workflows-retire) | Remove a code version from those deployed. |
| [`run`](#mz-workflows-run) | Run the runtime, which workers connect to. |
| [`serve`](#mz-workflows-serve) | Connect a worker serving an app to a runtime. |
| [`dev`](#mz-workflows-dev) | Deploy, run the runtime and connect one worker to it in one process. |
| [`why`](#mz-workflows-why) | Say where a case stands and what it waits for. |
| [`decide`](#mz-workflows-decide) | Record the decision on an `unknown` effect. |
| [`stop`](#mz-workflows-stop) | Stop a case as if its row left. |
| [`rollout plan`, `rollout apply`](#mz-workflows-rollout) | Preview or apply moving a workflow's cases to another code version. |
| [`maintain`](#mz-workflows-maintain) | Run maintenance once. |
| [`export`](#mz-workflows-export) | Write an audit trail as JSON lines. |
| [`reset`](#mz-workflows-reset) | Drop the engine schema and all its state. |

`module:APP` names an `App` object: the attribute `APP` of the module `module`, imported with the working directory on the import path. A `TARGET` argument is either `module:APP`, whose manifest is taken from the imported code, or the path of a manifest JSON file.

## mz-workflows manifest

```
mz-workflows manifest module:APP [--out FILE]
```

Prints the app's manifest as JSON, or writes it to `FILE`, and connects to nothing. Use it to build the manifest where your code is, for example in CI, and deploy the file from a host that does not import the code.

```
mz-workflows manifest examples.workflows.refunds.app:APP --out refunds.json
mz-workflows deploy refunds.json
```

## mz-workflows sql

```
mz-workflows sql [--part tables|views|maintenance|all] TARGET...
```

Prints the engine's SQL generated from the given manifests, and connects to nothing. `--part` picks the tables, the views, the maintenance statements, or all three (the default). Use it to review what `deploy` will run, or to apply the SQL with your own tooling.

## mz-workflows deploy

```
mz-workflows deploy [--url URL] [--schema agents] [--replace] TARGET...
```

Creates the engine schema and any missing tables, records the given manifests in the engine, then drops and recreates every view in the schema. Keeps all state.

The manifests deployed are the *deployed set*. A deploy adds the given code versions to it, and a manifest takes the place of the one already deployed for the same `code_version`. With `--replace`, the deployed set becomes exactly the given manifests. Restart the runtime afterwards: dropping the views ends its subscriptions, and it reads the deployed set when it starts. Prints the number of workflows, relations and views deployed and the code versions now deployed.

```
mz-workflows deploy examples.workflows.refunds.app:APP
```

See [installing the engine](deploying.md#installing-the-engine).

## mz-workflows retire

```
mz-workflows retire [--url URL] [--schema agents] [--force] CODE_VERSION
```

Removes a code version from the deployed set. It is refused while a rollout names the version, an open case is assigned to it, or an effect in flight or an open observation recorded it. `--force` removes it anyway and undoes nothing: its cases park until a rollout moves them. Restart the runtime afterwards. See [retiring a code version](deploying.md#retiring-a-code-version).

## mz-workflows run

```
mz-workflows run [--url URL] [--schema agents] [--listen 127.0.0.1:8766]
              [--tls-cert FILE --tls-key FILE]
              [--invoke-concurrency 16] [--invoke-headroom 2] [--call-concurrency 128]
              [--effect-concurrency 32] [--seal-concurrency 16] [--log-level info]
```

Runs the runtime until it is stopped or a loop fails. It serves the deployed set, and exits with an error when no engine is deployed in the schema. Workers connect to it. Run exactly one per engine schema. It reads the workers' bearer token from `$MZ_WORKFLOWS_TOKEN`.

| Option | Meaning |
|---|---|
| `--listen HOST:PORT` | Where workers connect. A host that is not loopback needs `$MZ_WORKFLOWS_TOKEN`, and the runtime refuses to start without it. |
| `--tls-cert FILE`, `--tls-key FILE` | Serve `wss://` with this certificate chain and its private key. |
| `--invoke-concurrency N` | Cases invoked at once, and the most invocations in flight across all workers. Each holds a database connection. |
| `--invoke-headroom N` | Invocations kept in flight on each worker beyond what its bodies' waits call for. |
| `--call-concurrency N` | Observations in flight at once, and the most on one worker. |
| `--effect-concurrency N` | Effects admitted, sent or recovered at once, and the most actions in flight on one worker. |
| `--seal-concurrency N` | Seals in flight at once. |
| `--log-level LEVEL` | Python log level. |

Other settings need a [`RuntimeConfig`](setup.md#runtime-settings). [Connecting workers to the runtime](setup.md#connecting-workers-to-the-runtime) explains the token and TLS.

## mz-workflows serve

```
mz-workflows serve module:APP --runtime URL [--token TOKEN] [--insecure] [--workers auto|N]
                   [--switch-interval 0.00025] [--log-level info]
```

Starts worker processes that each import the app and connect to the runtime at `URL`, which is `ws://host:port` or `wss://host:port`. Each worker has its own connection. The command runs until it is stopped. A worker connects again with a backoff whenever it is refused or disconnected, so the workers can start before the runtime or before their code is deployed. A worker that exits is started again. On `SIGTERM` or `SIGINT` every worker drains: it answers the work it has, then exits, and the command exits after the last one.

| Option | Meaning |
|---|---|
| `--runtime URL` | Where the runtime listens. Required. `ws://` is accepted for loopback hosts only. |
| `--token TOKEN` | The runtime's bearer token. Defaults to `$MZ_WORKFLOWS_TOKEN`. |
| `--insecure` | Allow `ws://` to a host that is not loopback, and do not verify a `wss://` certificate. |
| `--workers auto\|N` | How many worker processes to run. `auto`, the default, is one per core this process may use, within the container's CPU limit. |
| `--switch-interval SECONDS` | Each worker's Python thread switch interval. It applies to every thread in the worker, yours included. |
| `--log-level LEVEL` | Python log level. |

```
mz-workflows serve examples.workflows.refunds.app:APP --runtime ws://127.0.0.1:8766
```

The command exits with status 78 if a worker cannot import the app. See [running workers](deploying.md#running-workers).

## mz-workflows dev

```
mz-workflows dev module:APP [--url URL] [--schema agents] [--port 0] [--log-level warning]
```

For development. Deploys the engine from the app alone, replacing whatever was deployed, runs the runtime listening on a local port (a free one by default, or `--port`), and connects one worker to it, in one process. The two still talk over a WebSocket. Once it has started it prints the runtime's URL, `ws://127.0.0.1:PORT`, which further workers can connect to. `--url` falls back to a local Materialize on port 16875, and the command prints how to start one with Docker if none answers. The relations the workflows read must exist first.

```
mz-workflows dev examples.workflows.refunds.app:APP
```

## mz-workflows why

```
mz-workflows why [--url URL] [--schema agents] WORKFLOW CASE
```

Prints where a case stands and what it waits for, from one consistent read. It includes the steps, iterations and children under the case, so you do not need their IDs. `CASE` is a case ID: the row key for a row's first stay, and `KEY~n` for its later stays (`Client.stays` lists them).

```
$ mz-workflows why order_exception case-7
order_exception/case-7: waiting, run 2 on refunds-1 (read result:case:order_exception.triage/case-7%2Ftriage%2F3b598f0f083534c1)
  waits on step choose (order_exception.choose/case-7/choose/e2a09a7d8c9444b7)
  asks a person: refund
  order_exception.choose/case-7/choose/e2a09a7d8c9444b7: waiting, run 2 on refunds-1 (read result:9da2e5c337cc8d860d424d9919d1ba6e)
    waits on approval 'refund' in queue refunds, until 2026-11-10T22:39:42+00:00
  finished under it: 1
```

The first line gives the status, the newest run's number and code version, and why it ran. The status is one of:

| Status | Meaning |
|---|---|
| `absent` | No case of this ID exists, and none ever ran. Check the workflow name and case ID. |
| `new` | The case exists and has not run yet. |
| `waiting` | Its newest run waits for something. The `waits on` lines say what. |
| `live` | Its newest run returned without ending the case. The `output` line shows its current outcome. It runs again when something it read changes. |
| `sealing` | Its newest run returned `ctx.end(value)`, and the runtime is about to seal it. |
| `done` | It ended with `ctx.end`. The `output` line shows its result. |
| `ended` | Its row left the cases view. The `undo` lines show its maintained effects being undone. |
| `failed` | Its newest run raised. The `error` line shows why. It runs again when something it read changes. |
| `stopped` | It was stopped with `mz-workflows stop` or `Client.stop`. The `undo` lines show its maintained effects being undone. |

Further lines say what the case waits on (a step, a child, an approval, a timer, an event, the operator's decision on an `unknown` effect), whether it is due to run again and why, the approvals it asks, each effect it holds or that waits at the gate with the first reason, and each undo running or waiting for it. A case waiting for a decision shows a line like:

```
  waits on a decision for effect email.send ["case-9","apology"] (4b1e0c2a9f3d...)
```

From Python, `client.describe(workflow, case_id)` or `client.case(workflow, case_id).describe()` returns the same as a `CaseDescription`, and `str()` of it is this text.

## mz-workflows decide

```
mz-workflows decide [--url URL] [--schema agents] EFFECT_ID reissue|done|abandon
                 --by NAME [--result JSON] [--note TEXT]
```

Records the one decision on an effect in state `unknown`. `--by` names who decided and is required. `--result` is the JSON result to record with `done`, and is refused with any other choice. `--note` is free text for the audit trail. The command refuses an effect that is not `unknown` and an effect that already has a decision. A decision is never changed.

```
mz-workflows decide 4b1e0c2a9f3d... done --by ana --note "provider shows the email delivered at 14:02"
```

Read [unknown effects](unknown-effects.md) before you use it. It is `Client.decide` from the command line.

## mz-workflows stop

```
mz-workflows stop [--url URL] [--schema agents] WORKFLOW KEY
```

Stops a case: it ends as if its row left the cases view. For a workflow with a cases view, `KEY` is the row key and the row's newest stay is stopped. For a workflow started from code, `KEY` is the case ID. Every effect the case maintains and has not committed is undone, every commit not yet sent is withdrawn, and the children the case declared end the same way. Committed effects stay. A case that already ended with `ctx.end` is unaffected. Prints `stopped WORKFLOW/KEY`.

```
$ mz-workflows stop order_exception case-9
stopped order_exception/case-9
```

A stopped case never runs again under its ID. If its row leaves and comes back, the new stay is a new case. See [stopping a case](runbooks.md#stopping-a-case). It is `Client.stop` from the command line.

## mz-workflows rollout

```
mz-workflows rollout plan  [--url URL] [--schema agents] WORKFLOW --to VERSION [--app module:APP]
                        [--canary PERCENT] [--drain]
mz-workflows rollout apply [--url URL] [--schema agents] WORKFLOW --to VERSION [--app module:APP]
                        [--canary PERCENT] [--drain] [--force]
```

`plan` prints what moving the workflow's live cases to code version `VERSION` would change, and writes nothing. It imports the code of `VERSION` and runs its bodies in the command's own process. `apply` plans, refuses when the plan would undo a confirmed effect, and otherwise writes the rollout row.

| Option | Meaning |
|---|---|
| `--to VERSION` | The code version to move to. Required. |
| `--app module:APP` | The code of `VERSION`, imported to plan. It must be the build deployed as `VERSION`. Not needed when no case would move. |
| `--canary PERCENT` | Move only this percent of cases, picked by case ID. |
| `--drain` | Cases that have already run keep their version. |
| `--force` | `apply` only: skip the plan and apply even if it undoes confirmed work. |

See [rolling out a new code version](deploying.md#rolling-out-a-new-code-version).

## mz-workflows maintain

```
mz-workflows maintain [--url URL] [--schema agents] [--retention-days 7]
```

Runs one pass of maintenance, generated from the deployed set: deletes stale runs and old answers, and archives ended cases whose effects are all final. `--retention-days` is how long after it ended a case may be archived. The runtime runs the same pass on a timer, so use this command for a one-off pass with another retention. See [maintenance and archiving](maintenance.md).

## mz-workflows export

```
mz-workflows export [--url URL] [--schema agents] --since TIME [--out FILE]
```

Writes the runs, intents, outbox rows, deadline rows and operators' decisions on unknown effects stamped at or after `TIME`, from the hot tables and the archive tables, as JSON lines `{"table", "archived_at", "row"}`. `archived_at` is null for a row that has not been archived. `TIME` is epoch milliseconds or an ISO 8601 time, UTC when it names no zone. Writes to standard output unless `--out` is given, and prints the row count to standard error.

```
$ mz-workflows export --since 2026-11-01 --out audit.jsonl
exported 5120 rows
```

## mz-workflows reset

```
mz-workflows reset [--url URL] [--schema agents] --yes
```

Drops the engine schema and everything in it: every case, every run, every outbox row. Effects already sent stay sent, and the engine forgets them. Use it in development, and before deploying with a new release of mz-workflows, which may store data differently (see [Upgrading mz-workflows](deploying.md#upgrading-mz-workflows)). It refuses without `--yes`. Stop the runtime first.
