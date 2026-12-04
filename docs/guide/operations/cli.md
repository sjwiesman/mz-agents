# The CLI

This page documents every `mz-workflows` command, for operators and for developers running the engine locally. Each command that connects to Materialize takes `--url` (default `$MZ_URL`) and `--schema` (default `agents`).

| Command | Does |
|---|---|
| [`sql`](#mz-workflows-sql) | Print the engine SQL for a set of manifests. |
| [`deploy`](#mz-workflows-deploy) | Create or update the engine in Materialize. |
| [`serve`](#mz-workflows-serve) | Serve an endpoint. |
| [`run`](#mz-workflows-run) | Run the runtime against endpoints. |
| [`dev`](#mz-workflows-dev) | Deploy, serve one endpoint and run the runtime in one process. |
| [`why`](#mz-workflows-why) | Say where a case stands and what it waits for. |
| [`decide`](#mz-workflows-decide) | Record the decision on an `unknown` effect. |
| [`stop`](#mz-workflows-stop) | Stop a case as if its row left. |
| [`rollout plan`, `rollout apply`](#mz-workflows-rollout) | Preview or apply moving a workflow's cases to another code version. |
| [`maintain`](#mz-workflows-maintain) | Run maintenance once. |
| [`export`](#mz-workflows-export) | Write an audit trail as JSON lines. |
| [`reset`](#mz-workflows-reset) | Drop the engine schema and all its state. |

A `MANIFEST` argument is either an endpoint URL, whose `GET /manifest` is fetched (with `$MZ_WORKFLOWS_SECRET` as a bearer token when set), or a path to a manifest JSON file.

## mz-workflows sql

```
mz-workflows sql [--part tables|views|maintenance|all] MANIFEST...
```

Prints the engine's SQL generated from the manifests, and connects to nothing. `--part` picks the tables, the views, the maintenance statements, or all three (the default). Use it to review what `deploy` will run, or to apply the SQL with your own tooling.

## mz-workflows deploy

```
mz-workflows deploy [--url URL] [--schema agents] MANIFEST...
```

Creates the engine schema and any missing tables, then drops and recreates every view in it. Keeps all state. Pass the manifests of every code version the runtime serves. Stop the runtime first and start it again after: dropping the views ends its subscriptions. Prints the number of workflows, relations and views deployed.

## mz-workflows serve

```
mz-workflows serve module:ENDPOINT [--host 127.0.0.1] [--port 8765]
```

Imports the `Endpoint` object `ENDPOINT` from `module` (with the working directory on the import path) and serves it over HTTP. With `$MZ_WORKFLOWS_SECRET` set, requests must carry it as a bearer token. Bind `--host 0.0.0.0` to serve beyond the local machine.

## mz-workflows run

```
mz-workflows run [--url URL] [--schema agents] --endpoint URL [--endpoint URL]...
              [--deploy] [--invoke-concurrency 16] [--call-concurrency 128]
              [--effect-concurrency 32] [--seal-concurrency 16] [--log-level info]
```

Runs the runtime until it is stopped or a loop fails. Run exactly one per engine schema.

| Option | Meaning |
|---|---|
| `--endpoint URL` | An endpoint to serve. Repeat it for each code version and each endpoint. Required. |
| `--deploy` | Deploy the engine from the endpoints' manifests before starting. |
| `--invoke-concurrency N` | Cases invoked at once. Each holds a database connection. |
| `--call-concurrency N` | Observations in flight at once. |
| `--effect-concurrency N` | Effects admitted, sent or recovered at once. |
| `--seal-concurrency N` | Seals in flight at once. |
| `--log-level LEVEL` | Python log level. |

Other settings need a [`RuntimeConfig`](setup.md#runtime-settings).

## mz-workflows dev

```
mz-workflows dev module:ENDPOINT [--url URL] [--schema agents] [--port 0] [--log-level warning]
```

For development. Deploys the engine, serves the endpoint on a local port (a free one by default), and runs the runtime against it, in one process. The two still talk HTTP. `--url` falls back to a local Materialize on port 16875, and the command prints how to start one with Docker if none answers. The relations the workflows read must exist first.

```
mz-workflows dev examples.workflows.refunds.app:ENDPOINT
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
mz-workflows rollout plan  [--url URL] [--schema agents] WORKFLOW --to VERSION [--endpoint URL]
                        [--canary PERCENT] [--drain]
mz-workflows rollout apply [--url URL] [--schema agents] WORKFLOW --to VERSION [--endpoint URL]
                        [--canary PERCENT] [--drain] [--force]
```

`plan` prints what moving the workflow's live cases to code version `VERSION` would change, and writes nothing. `apply` plans, refuses when the plan would undo a confirmed effect, and otherwise writes the rollout row.

| Option | Meaning |
|---|---|
| `--to VERSION` | The code version to move to. Required. |
| `--endpoint URL` | The endpoint serving `VERSION`, used to plan. Not needed when no case would move. |
| `--canary PERCENT` | Move only this percent of cases, picked by case ID. |
| `--drain` | Cases that have already run keep their version. |
| `--force` | `apply` only: skip the plan and apply even if it undoes confirmed work. |

See [rolling out a new code version](deploying.md#rolling-out-a-new-code-version).

## mz-workflows maintain

```
mz-workflows maintain [--url URL] [--schema agents] [--retention-days 7] MANIFEST...
```

Runs one pass of maintenance: deletes stale runs and old answers, and archives ended cases whose effects are all final. `--retention-days` is how long after it ended a case may be archived. The runtime runs the same pass on a timer, so use this command for a one-off pass with another retention. See [maintenance and archiving](maintenance.md).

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

Drops the engine schema and everything in it: every case, every run, every outbox row. Effects already sent stay sent, and the engine forgets them. Use it in development only. It refuses without `--yes`. Stop the runtime first.
