# Operations

This section is for the people who deploy and run mz-workflows, and who handle the situations that need a person: an effect nobody can vouch for, a conflict between two versions of a refund, an undo that failed. It assumes you can run Python processes and connect to a database with a SQL client. It does not assume you know Materialize.

## What you run

An mz-workflows deployment has three kinds of process:

- **Materialize**, a database that keeps SQL views up to date as their inputs change. It holds all durable state, and its views make every decision: which case must run, which effect may be sent, which case ends.
- **The runtime**, one Python process per engine schema. It watches the views and moves rows: it runs bodies on workers, sends effects to their actions, answers observations, and writes the results back. It listens for workers on a WebSocket.
- **Workers**, stateless processes that host your workflow, observable and action code. Each serves one code version, the `Endpoint` object in your code. Workers dial the runtime, so they need no inbound port, and you run as many of a version as its load needs.

Nothing else keeps state. A restart of the runtime or of a worker loses no work, because the tables say what to do next.

## This is a proof of concept

mz-workflows is built to show that its execution model is sound and useful. It is not built for uptime. One runtime runs per engine schema, with no standby, no failover and no fencing. While the runtime is down, nothing is run, sent or sealed, though no deadline or decision is lost. Do not use it for a workload with an uptime target.

## Pages

| Page | Read it when you want to |
|---|---|
| [Architecture](architecture.md) | Know which processes, tables, views and loops exist and what each holds. |
| [Requirements and setup](setup.md) | Prepare Materialize, connect your source systems, configure the runtime, and secure the connection between workers and the runtime. |
| [Deploying](deploying.md) | Install the engine, start the runtime and workers, and roll a new code version out to running cases. |
| [The CLI](cli.md) | Look up an `mz-workflows` command. |
| [Observability](observability.md) | Know which views to query, what the traces contain, and what to alert on. |
| [Unknown effects](unknown-effects.md) | Decide an effect whose outcome the engine cannot know. |
| [Runbooks](runbooks.md) | Handle conflicts, stuck undos, waiting cases, failed effects, bad action deploys, refused, missing and dead workers, and stop cases. |
| [Maintenance and archiving](maintenance.md) | Understand what maintenance deletes and archives, and export an audit trail. |
| [Restarts and recovery](recovery.md) | Know what happens when the runtime stops and starts again. |
| [The ddir engine](ddir.md) | Run workflows on ddir, an in-memory dataflow engine, instead of Materialize. |

## What needs a person

Most of the time the engine needs nobody. These situations do, and each has a runbook:

| Situation | Where you see it | Runbook |
|---|---|---|
| An effect ended `unknown` | `Client.unknown_effects()`, `stuck_effects` | [Unknown effects](unknown-effects.md) |
| Two versions of one business key conflict | `conflicts` | [Conflicts](runbooks.md#conflicts-between-versions) |
| An undo ended `failed` or `unknown` | `stuck_compensations` | [Stuck compensations](runbooks.md#stuck-compensations) |
| A case waits and you do not know why | `mz-workflows why`, `held`, `due` | [Waiting cases](runbooks.md#a-case-is-waiting-held-or-not-progressing) |
| A `failed` effect keeps its business key | `held`, `conflicts` | [Failed effect](runbooks.md#a-failed-effect-blocks-a-business-key) |
| Many effects went `unknown` after an action deploy | `Client.unknown_effects()` | [Bad action deploy](runbooks.md#a-bad-action-deploy-made-many-effects-unknown) |
| A worker is refused as not deployed | The worker's and the runtime's logs | [Refused worker](runbooks.md#a-worker-is-refused-not-deployed) |
| A code version has no worker connected | The runtime's log, `due` | [Waiting for a worker](runbooks.md#work-is-waiting-for-a-worker) |
| A worker died while an action ran | The runtime's log, `Client.unknown_effects()` | [Dead worker](runbooks.md#a-worker-died-mid-action) |
| A case must stop | `mz-workflows stop` | [Stopping](runbooks.md#stopping-a-case) |
| A commit was declared again with other args | `notices` | [Observability](observability.md#effects) |
| A reviewer must answer an approval | `approvals` | Your reviewers' UI, through `Client.approvals` and `Client.respond` |

## Related sections

- [Concepts](../concepts/index.md) explains cases, runs, effects, ownership and undo. The runbooks link there for each term.
- [Programming](../programming/index.md) is for the authors of workflows and actions.
- [Reference](../reference/index.md) lists every API in full.
- [Patterns](../patterns/index.md) shows complete designs.
