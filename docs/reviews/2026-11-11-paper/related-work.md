# Related-work review: is the comparison fair and complete?

Reviewer angle: does `docs/papers/mz-agents.md` position itself fairly against the whole field of durable execution, workflow engines, reactive systems and the transactional-workflow literature, and is `comparisons/` a fair benchmark?

Date: 2026-11-11. Inputs read: `docs/papers/mz-agents.md` (sections 1, 2, 3.7 to 3.9, 7, 8, references), `comparisons/COMPARISON.md`, `comparisons/README.md`, `comparisons/*/NOTES.md` (negative claims only), `README.md`.

## How to read the evidence

Every external claim carries a URL. Claims are tagged:

- **[V]** checked this session against the linked page or a search result that quoted it.
- **[M]** from the reviewer's memory of the paper or product. The URL is believed correct but was not opened this session. Check bibliographic details before they go into the reference list.

Nothing in the repo was run. The Restate and DBOS scenario code was not re-read line by line, so comments about those implementations rest on `NOTES.md` and `COMPARISON.md`.

## Verdict

The paper's related work is thin for its claims. It cites 15 references, two durable-execution products (Temporal, Azure Durable Functions) and no workflow research after 1987 other than the Durable Functions semantics paper. Restate and DBOS, the two systems the repo benchmarks against, are not cited in the paper at all. The paper also contains no measured comparison: section 7 says "against a replaying framework's seconds" with no number or citation.

The individual mechanisms are almost all prior art. What looks defensible as new is the combination, and one specific piece: effect ownership computed as a maintained view, so that withdrawal and compensation are a diff between committed effects and the declarations of the latest valid runs. The paper should claim that and attribute the rest.

The benchmark is tilted. Three of eight scenarios (S2, S3, S8) test exactly the two things mz-agents was built for, CDC ingestion is counted as free for mz-agents and as missing infrastructure for everyone else, only mz-agents ran all eight scenarios, and no scenario tests throughput, latency, availability, pinning, queues or fan-out, where the README itself says mz-agents loses.

## 1. Map of systems against the paper's key ideas

Columns:

- **Reval**: reads recorded and revalidated continuously, with re-execution when a read changes.
- **Ext data**: reacts to changes in data owned by another system without user-written polling.
- **Effect gate**: built-in deduplication or at-most-once control for external effects, beyond "use an idempotency key".
- **Declared undo**: compensation attached to the action or step as a declaration, not hand-written control flow.
- **Logical time**: workflow-visible time comes from the engine's log or clock, not the process clock.
- **Replay rule**: does the author carry a control-flow determinism rule? (Listed because the paper's abstract generalizes this to all durable execution.)

### Durable execution engines

| System | Reval | Ext data | Effect gate | Declared undo | Logical time | Replay rule | Sources |
|---|---|---|---|---|---|---|---|
| Temporal, Cadence | no | no (signals, updates, or user-run CDC) | partial: at-least-once by default, at-most-once with `maximum_attempts=1`; workflow ID uniqueness | no (code; Java SDK has a Saga helper) | yes (replayed `workflow.now`, time-skipping test server) | yes, or pin with Worker Versioning | [V] https://docs.temporal.io/standalone-activity , https://docs.temporal.io/activity-definition , https://docs.temporal.io/worker-versioning , https://docs.temporal.io/sending-messages |
| Restate | no | partial: native Kafka subscriptions, so CDC through Debezium needs no consumer code | partial: invocation idempotency keys, exactly-once state and messaging inside Restate, `ctx.run` at-least-once with retry caps | no (code; documented rollback pattern) | partial | yes; deployments immutable and pinned | [V] https://docs.restate.dev/develop/python/durable-steps , https://docs.restate.dev/guides/error-handling , https://docs.restate.dev/operate/versioning , https://docs.restate.dev/ai/patterns/rollback.md |
| DBOS | no | partial: `dbos.enqueue_workflow` and `dbos.send_message` are PL/pgSQL functions callable from triggers in the same database; a TypeScript DB-trigger receiver package exists; Kafka consumer | partial: workflow IDs and queue deduplication; datasource transactions commit user SQL and the checkpoint together, exactly-once for same-database writes | no | partial | yes (same checkpoints in order), `patch`, versions | [V] https://docs.dbos.dev/explanations/system-tables , https://dbos.dev/blog/running-durable-workflows-from-postgres-udfs , https://www.pkgstats.com/pkg:@dbos-inc/pgnotifier-receiver , https://docs.dbos.dev/python/tutorials/upgrading-workflows |
| Inngest | no, but the handler is re-invoked from the top for every step with memoized step results | partial to yes: Postgres row changes become events through the Neon integration (logical replication); `waitForEvent` with match expressions; `cancelOn` cancels a running function on a matching event | partial: event and function idempotency keys, debounce, rate limits | no | no | weak: steps matched by ID, code outside steps re-runs | [V] https://www.inngest.com/features/step-functions , https://inngest.com/docs/features/events-triggers/neon , https://www.inngest.com/docs/reference/typescript/functions/cancel-on , https://inngest.com/docs/functions/cancellation |
| Hatchet | no | no (events pushed to it) | partial ("exactly-once" for durable tasks by event-log replay) | no | no | yes ("deterministic given the event history") | [V] https://docs.hatchet.run/v1/durable-tasks , https://hatchet.run/blog/durable-execution |
| Trigger.dev v4 | no | no | partial: idempotency keys on triggers and waits, cached by key | no | no | **no**: CRIU checkpoint and restore of the process, not replay | [V] https://trigger.dev/docs/how-it-works , https://trigger.dev/blog/trigger-v4-ga |
| Azure Durable Functions, Durable Task | no | no; the documented answer to S3 is the polling "monitor pattern" | no (activities at-least-once) | no | yes (`CurrentUtcDateTime` replayed) | yes for orchestrators; "entity functions do not have any specific code constraints" | [V] https://learn.microsoft.com/azure/azure-functions/durable/durable-functions-code-constraints , https://learn.microsoft.com/en-us/azure/azure-functions/durable/durable-functions-monitor-python |
| AWS Step Functions | no | no (EventBridge rules start executions) | partial: Standard workflows are exactly-once at the execution level | partial: `Catch` transitions in the state machine | n/a | **no**: declarative state machine | [V] https://docs.aws.amazon.com/step-functions/latest/dg/choosing-workflow-type.html |
| AWS Lambda durable functions (exists, announced December 2025) | no | no; has "wait for condition" polling | **yes, closest to the gate**: steps take at-most-once or at-least-once execution semantics | no | partial | yes (checkpoint and replay; operation names and types validated) | [V] https://docs.aws.amazon.com/lambda/latest/dg/durable-basic-concepts.html , https://docs.aws.amazon.com/lambda/latest/dg/durable-execution-sdk.html |
| Cloudflare Workflows (GA April 2025) | no | no (`waitForEvent`) | no | no | no | weak: steps cached by name | [V] https://blog.cloudflare.com/workflows-ga-production-ready-durable-execution/ , https://developers.cloudflare.com/workflows |
| Vercel Workflow (exists, Workflow DevKit, beta) | no | no | no | no | yes (`Date.now` and `Math.random` fixed during replay) | yes (deterministic replay of an event log) | [V] https://vercel.com/docs/workflow , https://vercel.com/blog/introducing-workflow |
| Dapr Workflows | no | no (external events) | no | no (code) | yes (Durable Task lineage) | yes | [V] https://dapr.io/workflow/ |
| Netflix Conductor, Orkes | no | partial: event handlers on queues and topics | no ("idempotency is enforced at the worker boundary") | **yes**: `failureWorkflow` declared on the definition | n/a | **no**: JSON definition, workers are plain code | [V] https://docs.conductor-oss.org/devguide/cookbook/saga-compensation.html , https://docs.conductor-oss.org/architecture/durable-execution.html , https://docs.conductor-oss.org/devguide/bestpractices |
| Camunda 8, Zeebe (not on the requested list, should be) | partial: conditional events re-evaluate a FEEL condition when referenced variables change and can interrupt running work; variables only, not external tables | partial: message correlation, connectors | no | **yes**: BPMN compensation boundary events and handlers | n/a | **no**: BPMN; process instance migration for running instances | [V] https://docs.camunda.io/docs/components/modeler/bpmn/conditional-events/ , https://docs.camunda.io/docs/components/modeler/bpmn/compensation-events/ , https://docs.camunda.io/docs/components/modeler/bpmn/compensation-handler/ |
| LittleHorse | no | partial: Kafka connectors start runs and post events | no | partial: failure handlers in the `WfSpec` | n/a | **no**: spec compiled from a DSL | [V] https://docs.littlehorse.io/server/architecture-and-guarantees , https://littlehorse.io/docs/server/concepts/workflows |
| Golem | no | no | partial: per-region idempotence mode and atomic regions control whether an outgoing call is retried after a crash | no | yes (oplog) | no author rule: WebAssembly oplog replay is transparent | [V] https://learn.golem.cloud/v1.5/develop/durability |
| Resonate | no | no | partial: durable promise ID is the idempotency key | no | no | yes ("re-running a durable function from the beginning with deduplication via durable promises") | [V] https://docs.resonatehq.io/concepts/durable-promise , https://docs.resonatehq.io/spec/execution-model/recovery-protocol |
| Flink Stateful Functions | no | **yes**: any Flink source, including CDC, is an ingress | partial: exactly-once state and messaging from ingress to egress; external calls are still the user's problem | no | partial (delayed messages; Flink proper has event time) | **no**: functions are stateless HTTP endpoints invoked with their state, the same split as mz-agents' endpoint protocol | [V] https://flink.apache.org/2020/04/07/stateful-functions-2.0-an-event-driven-database-on-apache-flink/ , https://flink.apache.org/2021/08/31/stateful-functions-3.1.0-release-announcement/ |
| Akka SDK, Pekko persistence | no | partial: Consumers and Views subscribe to other services' events | no | partial: per-step `failoverTo` compensation steps | no | no (event-sourced state, not code replay) | [V] https://doc.akka.io/sdk/workflows.html , https://akka.io/blog/saga-patterns-in-akka-part-5-orchestration-with-workflows |
| Orleans | no | partial (streams) | no | no | no | no (virtual actors with persisted state) | [M] https://www.microsoft.com/en-us/research/publication/orleans-distributed-virtual-actors-for-programmability-and-scalability/ |
| Dagster | **partial, at asset grain**: declarative automation re-materializes an asset whenever an upstream dependency updates | partial: sensors and automation conditions | no | no | partial (partitions) | no | [V] https://docs.dagster.io/guides/automate/declarative-automation/customizing-automation-conditions/customizing-eager-condition , https://docs.dagster.io/guides/automate/declarative-automation/migrating-from-sensors |
| Airflow 3 | no | partial: asset-aware scheduling and `AssetWatcher` triggers start DAG runs on external events | no | no | yes (logical date) | no | [V] https://airflow.apache.org/docs/apache-airflow/3.2.0/authoring-and-scheduling/asset-scheduling.html |
| Convex (not on the requested list, should be) | **yes for queries**: the read set of every query is tracked and the query re-runs when it is invalidated; mutations are OCC over the same read sets and retried automatically | no (its own database only) | partial: scheduled mutations exactly once, actions at most once | no | no | Workflow component is deterministic replay | [V] https://docs.convex.dev/understanding/overview , https://docs.convex.dev/database/advanced/occ , https://docs.convex.dev/using/scheduling , https://www.convex.dev/components/workflow |

### Agent frameworks with durability

| System | Reval | Ext data | Effect gate | Declared undo | Logical time | Replay rule | Sources |
|---|---|---|---|---|---|---|---|
| LangGraph | no; but on resume "the runtime restarts the entire node from the beginning", the same re-run-from-the-top shape at node grain | no | no; docs ask for idempotent side effects and `@task` wrappers | no | no | partial (tasks must be deterministic) | [V] https://docs.langchain.com/oss/python/langgraph/durable-execution |
| OpenAI Agents SDK on Temporal (GA March 2026) | no | no | inherits Temporal | no | inherits | inherits; MCP servers are outside the guarantee | [V] https://temporal.io/blog/announcing-openai-agents-sdk-integration , https://docs.temporal.io/develop/python/integrations/openai-agents |
| Pydantic AI durable execution | no | no | inherits backend (Temporal, DBOS, Prefect, Restate) | no | inherits | inherits | [V] https://pydantic.dev/docs/ai/durable-execution/overview/ |
| Mastra | no | no | no | no | no | snapshot suspend and resume, or Inngest memoized steps | [V] https://mastra.ai/docs/long-running-agents/durable-agents |
| Apache Flink Agents (0.1.0, late 2025) | no | **yes**: agents are operators on Flink streams, so CDC is an input | partial: inherits Flink checkpointing (vendor claim, not checked against project docs) | no | yes (event time) | no | [V] https://cwiki.apache.org/confluence/display/FLINK/FLIP-531%3A+Initiate+Flink+Agents+as+a+new+Sub-Project , https://confluent.io/blog/event-driven-flink-agents-enterprise-ai |
| Pathway | **partial**: Python pipelines on a Differential Dataflow engine that revise outputs when inputs change; LLM and RAG tooling; no effect or compensation model | yes (connectors) | no (free tier at-least-once) | no | yes | no | [V] https://pathway.com/developers/user-guide/introduction/why-pathway/ |

### Reading the table

- No production durable-execution engine does continuous read-set revalidation of a workflow body. That part of the positioning holds.
- "Reacts to external data" is not the empty column the paper and `COMPARISON.md` present. Inngest (Neon), DBOS (triggers into `dbos.*` functions), Restate (Kafka ingress), Flink (CDC sources), Camunda (conditional events), Dagster and Airflow (asset conditions) all have a documented path. mz-agents' advantage is that the read is the subscription and the decision is re-derived, not that others are blind.
- The "replay forces determinism" framing is true of Temporal, Durable Functions, Restate, DBOS, Hatchet, Lambda durable functions, Vercel and Dapr. It is false of Step Functions, Conductor, Camunda, LittleHorse, Trigger.dev, Golem, StateFun, Akka and Orleans.

## 2. Mischaracterizations, with quotes and fixes

### M1. All durable execution is replay (paper, abstract and section 1)

> "Durable-execution systems make such processes survive failures by replaying an event history, which forces control-flow determinism onto application code and makes reacting to changed inputs a separate mechanism."

Overgeneralized. Trigger.dev checkpoints the process with CRIU [V https://trigger.dev/docs/how-it-works]. Step Functions, Conductor, Camunda and LittleHorse interpret a declarative definition and put no determinism rule on worker code (sources in the table). Azure's own docs say entity functions carry no code constraints [V https://learn.microsoft.com/azure/azure-functions/durable/durable-functions-code-constraints].

Fix: "Replay-based durable-execution systems (Temporal, Durable Functions, Restate, DBOS) ...", and add one paragraph to section 8 that separates four families: history replay, step memoization with re-invocation (Inngest, Cloudflare, Lambda durable functions), interpreted definitions (Step Functions, Conductor, BPMN engines), and process snapshot (Trigger.dev, Golem's oplog).

### M2. Code change "needs a versioning API" (paper, section 1)

> "That is control-flow determinism, and it is why changing workflow code mid-flight needs a versioning API"

Incomplete as of 2026. Temporal Worker Versioning went GA on 2026-03-30: pinned workflows "are guaranteed to finish on one deployment version" and need no patching, while auto-upgrade workflows still need it [V https://temporal.io/blog/ga-worker-versioning-public-preview-upgrade-on-continue-as-new , https://docs.temporal.io/worker-versioning]. Restate pins invocations to immutable deployments [V https://docs.restate.dev/operate/versioning]. `COMPARISON.md` S8 for Temporal mentions only `workflow.patched`.

Fix: state the real distinction, which the paper's S8 argument already rests on. Replay systems now make it easy to keep old cases on old code. None of them applies new logic to a case that is already waiting without a hand-written wake-up path. Add Worker Versioning to the Temporal S8 notes and say why pinning does not meet the scenario.

### M3. "No framework feature closes that window" for non-idempotent effects (`COMPARISON.md`, "Email exactly once")

> "Temporal, Restate and DBOS each send at least once. A crash after `mail.send` returns but before the result is recorded sends the mail again, and no framework feature closes that window."

Wrong for Temporal. Its docs say "Set Maximum Attempts to 1 for at-most-once", and the fixed-retry pattern page describes the consequence: with `maximum_attempts=1`, a worker crash after the API responded "results in a permanent gap" [V https://docs.temporal.io/standalone-activity , https://docs.temporal.io/design-patterns/fixed-count-retries]. That is the same contract as mz-agents' `NotIdempotent`: at most once, with doubt surfaced (there as a timeout error to workflow code, here as `unknown` to an operator). One caveat from the search results: an SDK comment says local activities remain at-least-once even with max attempts 1.

Beyond the three compared systems, Lambda durable functions make this a first-class step option ("execution semantics (at-most-once or at-least-once)") [V https://docs.aws.amazon.com/lambda/latest/dg/durable-execution-sdk.html], Golem has a per-region idempotence mode [V https://learn.golem.cloud/v1.5/develop/durability], and Convex actions are at most once by default [V https://docs.convex.dev/using/scheduling].

Fix: rewrite the paragraph as "each defaults to at-least-once; Temporal can be configured at-most-once with `maximum_attempts=1`, which the Temporal S1 implementation should use for `mail.send`". Then re-score. I did not verify whether Restate's `max_attempts` or DBOS's non-retried step avoids re-execution after a process crash; the notes say they do not, and that should be confirmed by running them.

### M4. "Blind to data, even in the same Postgres" (`COMPARISON.md`, DBOS)

> "DBOS shares Postgres with the source tables, but that does not help. Its notifications fire only on writes to its own `dbos` schema."

> "Blind to data, even in the same Postgres."

Too strong. DBOS documents that the system database "includes PL/pgSQL functions that you can call from stored procedures or triggers": `dbos.enqueue_workflow` and `dbos.send_message`, with a `message_id` that makes a send exactly once [V https://docs.dbos.dev/explanations/system-tables , https://dbos.dev/blog/running-durable-workflows-from-postgres-udfs]. A trigger on `payment_state` that calls `dbos.send_message` is a few lines of SQL and gives transactional, sub-second delivery. DBOS also publishes a TypeScript "DB Trigger receiver" package [V https://www.pkgstats.com/pkg:@dbos-inc/pgnotifier-receiver]. `comparisons/dbos/NOTES.md` does mention the trigger option and rejects it as "DDL on the payments team's table". That constraint is defensible, but see M5: mz-agents needs a change on the same table.

Fix: "DBOS can be woken from a trigger on the source table through `dbos.send_message`, which needs DDL on a table another team owns. The scenario forbids that, so the implementation polls." Drop "blind".

### M5. CDC is free for mz-agents and missing infrastructure for everyone else (`COMPARISON.md`, `README.md`, `comparisons/README.md`)

> "Reacting to other teams' data is native, with no polling, signals or CDC consumers."

> "Each noted that the low-latency alternative is a CDC pipeline the user must build and run"

> "Temporal, Restate and DBOS each need a poller or a CDC-to-signal pipeline for this."

mz-agents is a CDC consumer. The same document's footprint row says "a Materialize cluster, CDC per source", and the paper's section 7 says "a CDC pipeline per source system". A Materialize Postgres source needs logical replication, a publication and replica identity on the upstream tables [M https://materialize.com/docs/sql/create-source/postgres/], which is a change to the payments team's database of the same kind the scenario forbids for DBOS triggers and for Debezium. The rules in `comparisons/README.md` ("Do not add infrastructure the framework does not provide ... no ... CDC consumers") then score the others 4 for S2 while mz-agents scores 2 with its CDC outside the count.

The honest statement is narrower and still favorable: mz-agents needs one CDC pipeline per source and no per-workflow routing code, where the others need the pipeline plus a hand-written mapping from row changes to workflow instances. Inngest narrows even that: its Neon integration turns row changes into `db/<table>.<op>` events with no user-run pipeline [V https://inngest.com/docs/features/events-triggers/neon].

Fix: reword all three passages, add a "with CDC allowed" column to S2 and S3 for every framework, and state mz-agents' requirement on the source database next to the scenario constraint.

### M6. "None of them can see a change to a table it does not own" (`COMPARISON.md`)

True of the three compared systems as products, but presented as a property of "every established framework". Counterexamples in section 1: Inngest with Neon, Flink CDC sources feeding StateFun or Flink Agents, Camunda conditional events for process variables, Dagster automation conditions. Fix: scope the sentence to Temporal, Restate and DBOS.

### M7. Unmeasured comparison in the paper (section 7)

> "S6 at 200 pages takes 95 to 100 s, against a replaying framework's seconds."

No number, system or citation, and `COMPARISON.md` states that Restate and DBOS were "Not run". Fix: run S6 on at least Temporal (already runnable) and DBOS, and report measured times, or cut the comparison to "we did not measure".

### M8. Spreadsheets as the only reactive ancestor (paper, section 8)

> "Spreadsheet-style recomputation, in which a cell is a function of the cells it read and recomputes when they change, is the user-facing feel of a body here."

No citation, and it skips the literature that states this model exactly (section 3 below, N1). Fix: cite self-adjusting computation, build systems with verifying traces, and STM `retry`.

### M9. "no determinism rules beyond 'be a function of what you read'" (paper, section 1 contributions)

This is a determinism rule, and a stronger one than it sounds: a body that reads a clock, a random number or an unordered iteration declares different effects on each run and flaps. Inngest, Cloudflare and Lambda durable functions state the same rule as "code outside steps must be deterministic" [V https://docs.aws.amazon.com/lambda/latest/dg/durable-basic-concepts.html]. Fix: say "no ordering rule" and name what replaces it.

### Checked and found accurate

- Temporal: signals, queries and updates are the mechanism for reacting after a step; child workflows cannot use a conflict policy and Update-with-Start must run from a client, so S4's activity-held client is the documented route [V https://docs.temporal.io/sending-messages].
- Azure Durable Functions: replay with deterministic orchestrators, and polling for S3-style waits (the documented monitor pattern).
- DBOS: `patch`, application versions, recovery by version [V https://docs.dbos.dev/python/tutorials/upgrading-workflows].
- Restate: immutable deployments, `ctx.run` retry options [V https://docs.restate.dev/develop/python/durable-steps].
- Not verified: "each wake-up replays the journal, so cost grows quadratically" (Restate S3). Plausible, but it needs a doc citation or a measurement.

## 3. Prior art for each claimed novelty

### N1. Continuous validation of a recorded read set, with re-execution (contribution 1; "validation never stops")

- **STM `retry`.** Harris, Marlow, Peyton Jones, Herlihy, "Composable memory transactions", PPoPP 2005. A transaction that calls `retry` blocks until a variable in its read set changes and is then "re-executed from scratch". This is section 3.4, "everything a body waits for is a read", in 2005 [V https://www.cs.tufts.edu/~nr/cs257/archive/tim-harris/composable.pdf]. The paper cites Kung and Robinson but not this, which is the closer ancestor.
- **Verifying traces in build systems.** Mokhov, Mitchell, Peyton Jones, "Build systems a la carte", ICFP 2018. Shake-style systems record the dependencies a task read, with their values, discover dependencies dynamically during execution, re-run the task when a recorded value no longer matches, and stop propagation with early cutoff. That is the `rollback` view plus a seal-like cutoff [V https://www.microsoft.com/en-us/research/uploads/prod/2018/03/build-systems-a-la-carte.pdf].
- **Self-adjusting computation and Adapton.** Acar 2005; Hammer et al., PLDI 2014 [M https://www.cs.cmu.edu/~rwh/students/acar.pdf , https://dl.acm.org/doi/10.1145/2594291.2594324].
- **Convex.** A shipping system whose queries are re-run when their tracked read set is invalidated, with OCC mutations over the same read sets [V https://docs.convex.dev/database/advanced/occ].
- **Level-triggered reconciliation.** Kubernetes controllers recompute desired state from current state on every change, under resource-version OCC. Burns et al., "Borg, Omega, and Kubernetes", ACM Queue 2016 [M https://queue.acm.org/detail.cfm?id=2898444].
- **Data-centric and artifact-centric workflows.** Hull et al., "Introducing the Guard-Stage-Milestone approach for specifying business entity lifecycles", WS-FM 2010: stages open and milestones are achieved or invalidated as data conditions change, with incremental and fixpoint semantics. GSM became OMG's CMMN, whose unit is a "case" [V https://doi.org/10.1007/978-3-642-19589-1_1 ; M https://www.omg.org/spec/CMMN/1.1/]. Camunda 8 conditional events are the product form [V https://docs.camunda.io/docs/components/modeler/bpmn/conditional-events/].
- **Continuous queries and active databases.** Terry et al., SIGMOD 1992; ECA rules [M].

What remains new: applying it to a workflow body that declares irreversible external effects, and bounding it with seals.

### N2. Seals (contribution 1)

- Early cutoff in build systems (above), memoization in self-adjusting computation, and React's `useMemo` are all "this sub-computation's result is fixed until its own inputs change".
- A sealed step is, as the paper says, a recorded result. That is a memoized step in Inngest, Cloudflare Workflows, DBOS, Restate and Lambda durable functions.
- The "sealed by a strictly later recheck" rule is a commit-time validation. It looks specific to this design.

### N3. Ownership: omission withdraws, suspension holds; compensation as a diff (contribution 2)

- **Truth maintenance.** Doyle 1979 [M]; in products, Drools `insertLogical`: a fact "remains in the working memory as long as the rule that logically inserted it remains true. When the rule is no longer true, the object is automatically retracted", with a justification counter across several supporters. This is the paper's shared effect with several emitters, withdrawn when the last owner stops declaring it [V https://docs.redhat.com/en/documentation/red_hat_decision_manager/7.13/html/developing_decision_services_in_red_hat_decision_manager/inference-and-truth-maintenance_decision-engine].
- **Declarative infrastructure.** Kubernetes owner references and garbage collection; Terraform destroying a resource that left the configuration [M https://queue.acm.org/detail.cfm?id=2898444].
- **React effects.** A component re-renders from the top, and an effect it no longer declares has its cleanup run [M https://react.dev/learn/synchronizing-with-effects].
- **Guesses and apologies.** Helland and Campbell, "Building on Quicksand", CIDR 2009: act on a guess, apologize by compensation when later knowledge contradicts it. The settle window and the orphan rule are an implementation of this essay, and it is the Helland paper the reference list is missing [V https://arxiv.org/abs/0909.1788].

The "held while a run is suspended" half has no direct antecedent that I found. That is the candidate novelty to foreground.

### N4. The commit gate (contribution 3)

- **Idempotency keys and outbox.** Helland is cited. Missing: Stripe's description of the pattern [M https://stripe.com/blog/idempotency].
- **Exactly-once effects in serverless workflows.** Olive's "locks with intent" (Setty et al., OSDI 2016) is a lock on a key plus a durable intent record that survives the holder's crash, which is the `admitted` then `attempting` outbox under a key lock [V https://www.usenix.org/conference/osdi16/technical-sessions/presentation/setty]. Beldi (Zhang et al., OSDI 2020) extends it to transactional serverless workflows with intent and write logs; Boki (Jia and Witchel, SOSP 2021) rebuilds it on shared logs [V via search summaries; M https://www.usenix.org/conference/osdi20/presentation/zhang-haoran , https://dl.acm.org/doi/10.1145/3477132.3483541]. Halfmoon (SOSP 2023) [V https://doi.org/10.1145/3600006.3613154]. Ramalingam and Vaswani, "Fault tolerance via idempotence", POPL 2013 [V https://www.microsoft.com/en-us/research/publication/fault-tolerance-via-idempotence/].
- **Reserve, then recheck under an owner token.** Fencing tokens and leases: Gray and Cheriton, SOSP 1989 [M https://doi.org/10.1145/74850.74870]; Kleppmann's fencing discussion [M https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html].
- **At-most-once with surfaced doubt.** Temporal `maximum_attempts=1`, Lambda durable step semantics, Convex actions (M3).
- **Budgets, pauses, circuit breakers as admission conjuncts.** Rate limits, concurrency keys and debounce exist as function options in Inngest, Hatchet and DBOS queues. Expressing them as view conjuncts is an implementation choice, not a new capability.
- **Settle window.** Debounce (Inngest), and "guesses" in Quicksand.

What remains new: identity by content across workflows, so equal effects from different cases share one commit, combined with hold-on-conflict instead of last-writer-wins. DBOS and Restate get the first half with a user-chosen key (the notes concede this for S4).

### N5. Declared compensation (section 3.8)

- WS-BPEL 2.0 compensation handlers on scopes [M http://docs.oasis-open.org/wsbpel/2.0/OS/wsbpel-v2.0-OS.html]; BPMN compensation events and handlers, shipping in Camunda 8 [V https://docs.camunda.io/docs/components/modeler/bpmn/compensation-events/].
- MassTransit Courier: an activity is a class with `Execute` and `Compensate`, and the routing slip runs compensations in reverse from its activity log [V https://masstransit.io/documentation/concepts/routing-slips].
- Conductor `failureWorkflow` [V https://docs.conductor-oss.org/devguide/cookbook/saga-compensation.html]; MicroProfile LRA `@Compensate` [M https://github.com/eclipse/microprofile-lra].
- Theory: Gray, "The transaction concept", 1981; Korth, Levy, Silberschatz, "A formal approach to recovery by compensating transactions", VLDB 1990; Wächter and Reuter, the ConTract model, 1992 [M].
- Recent: Stonebraker, Zhou, Kraft, Li, "Consistency and Correctness in Data-Oriented Workflow Systems", CIDR 2026, argues for workflow-level ACID with both physical backout and saga compensation in a database-oriented workflow system. It is the most direct current competitor to the paper's framing "a run is a transaction" and must be cited and contrasted [V https://vldb.org/cidrdb/2026/consistency-and-correctness-in-data-oriented-workflow-systems.html].

### N6. Logical time (section 3.9)

Not novel and not claimed as such, but uncited beyond Materialize docs. Replay engines already give workflows log-derived time (Temporal, Durable Functions, Vercel). Event time and timers as dataflow: Akidau et al., "The Dataflow Model", VLDB 2015 [M https://www.vldb.org/pvldb/vol8/p1792-Akidau.pdf]. Deterministic databases: Thomson et al., "Calvin", SIGMOD 2012, whose OLLP protocol also runs a reconnaissance read, re-checks the read set at execution and restarts on mismatch [M http://cs.yale.edu/homes/thomson/publications/calvin-sigmod12.pdf].

### N7. The engine as incrementally maintained views; thin runtime (contribution 5)

- **Systems logic as declarative queries.** BOOM Analytics (Alvaro et al., EuroSys 2010) wrote HDFS and a scheduler in Overlog; Dedalus (Alvaro et al., 2010) is Datalog in time [M https://dl.acm.org/doi/10.1145/1755913.1755937 , https://www2.eecs.berkeley.edu/Pubs/TechRpts/2009/EECS-2009-173.html]. Differential Datalog was built so a control plane (OVN) could be a non-incremental specification compiled to an incremental implementation [V https://benpfaff.org/papers/full-stack-sdn.pdf].
- **Scheduler state in a DBMS.** "DBOS: A DBMS-oriented operating system", VLDB 2022, and the CIDR 2022 progress report: scheduling, files and IPC on a transactional DBMS [V https://stanford.edu/~kkaffes/papers/dbos.pdf , https://vldb.org/cidrdb/2022/a-progress-report-on-dbos-a-database-oriented-operating-system.html]. TROD, CIDR 2023 [V https://arxiv.org/abs/2212.14161]. The paper's "behavior in any situation is a query against a view" is DBOS's thesis and should be credited.
- **Stateless endpoints driven by a dataflow.** Flink Stateful Functions 2.0 remote functions (sources in the table). Styx (Psarakis et al., SIGMOD 2025): serializable transactions over stateful functions on a streaming dataflow with exactly-once guarantees [V https://arxiv.org/abs/2312.06893]. Netherite (Burckhardt et al., VLDB 2022) [V https://www.vldb.org/pvldb/vol15/p1591-burckhardt.pdf]. Hydro and Anna [M https://www.cidrdb.org/cidr2021/papers/cidr2021_paper16.pdf , https://dsf.berkeley.edu/jmh/papers/anna_ieee18.pdf].
- **IVM theory after 1993.** DBSP (Budiu et al., VLDB 2023) [V https://arxiv.org/abs/2203.16684].
- **Reactive Python on Differential Dataflow.** Pathway (table).

What remains new: a workflow scheduler, validator, sealer and gate expressed as SQL views on a general-purpose IVM engine with temporal filters as timers. I found no prior system that does this.

### Summary of novelty after prior art

| Claimed idea | Status |
|---|---|
| Run as transaction with continuous validation | Prior art in STM `retry`, verifying traces, Convex, GSM. New in the durable-workflow setting. |
| Everything waited on is a read | STM `retry` (2005). |
| Seals | Early cutoff and step memoization. The validated-seal rule is new detail. |
| Ownership: complete withdraws, suspend holds | Withdraw half: truth maintenance, Kubernetes GC, React cleanup. Hold half: appears new. |
| Compensation from a maintained diff | Trigger is new for workflows; declared undo is old (BPEL, BPMN, Courier). |
| Idempotent gate under business key | Olive, Beldi, outbox, fencing. Content identity across cases with hold-on-conflict is a new combination. |
| Logical timestamps | Inherited from Materialize and Naiad; standard in replay engines. |
| Engine as IVM views | BOOM, DDlog, DBOS as ancestors. This instantiation appears new. |

## 4. Is the scenario set S1 to S8 representative?

No. It is a reasonable feature tour written from mz-agents' side of the table.

**Structural problems.**

1. **Selection.** S2 and S3 are the same capability (react to a row another team writes). S8 is the other headline capability (new code reaches waiting cases). S4's second half is content-keyed effect deduplication. So 3.5 of 8 scenarios test the narrow claim, and mz-agents' total lead (11 against 17, 18, 22) comes entirely from them: on S1, S5, S6, S7 the sums are mz-agents 6, DBOS 5, Restate 6, Temporal 8.
2. **Asymmetric infrastructure rule.** See M5. CDC is disallowed as "infrastructure the framework does not provide" for three systems and assumed for the fourth.
3. **Asymmetric verification.** By the document's own table, Restate and DBOS were "import-checked and lint-clean", not run; Temporal ran S1 to S7; only mz-agents ran S8. Difficulty scores for code that never executed are estimates.
4. **Asymmetric line counts.** Temporal's counts "include comments and docstrings. The others exclude them."
5. **Self-scored, single author.** The 1 to 5 scale is the authors' judgment, with no second scorer.
6. **Costs kept out of the sum.** Availability, footprint and latency are scored (mz-agents gets a 5 on availability) and then excluded from the total. The reader's eye lands on "11".
7. **Unmeasured headline.** S2 latency for mz-agents is "on the order of a second, not measured against a real Postgres source".

**Scenarios a fair benchmark would add, and who wins.**

| Scenario | What it tests | Likely winner |
|---|---|---|
| S9. Throughput: 10,000 short workflows of 5 steps | steps per second, p99 | DBOS, Restate, Temporal. mz-agents pays about 0.5 s per hop. |
| S10. Interactive chat turn with streamed tokens | request-path latency | Restate, Cloudflare, Trigger.dev |
| S11. Kill the engine node mid-run | failover time, duplicate work | Temporal, Restate, DBOS. mz-agents has one runtime and no failover. |
| S12. Fan-out to 10,000 children and join | scale-out, backpressure | Temporal, Hatchet, DBOS queues, Step Functions distributed map |
| S13. Rate limits, concurrency keys, priorities, fairness per tenant | queueing | Inngest, Hatchet, DBOS |
| S14. Code change where waiting cases must stay on the old rule | pinning (the opposite of S8) | Temporal Worker Versioning, Restate deployments. In mz-agents a redeployed endpoint "moves its cases without a plan or the guard". |
| S15. A policy row read by 100,000 open cases changes | invalidation fan-out | Systems that do not re-run: all three. This is the cost named in the paper's section 7. |
| S16. Source is a SaaS API with no CDC | does "a read is a subscription" survive | Tie. Everyone polls, mz-agents through tool refresh. |
| S17. Write to the application's own Postgres atomically with the step | exactly-once database effect | DBOS (datasource transactions). mz-agents routes it through the gate and CDC. |
| S18. Audit: why did case X take this branch three weeks ago | history | Temporal. mz-agents "deletes superseded runs". |
| S19. Time-skipping test of a 30-day timer | testability | Temporal. The README concedes it. |
| S20. Body with model output in control flow that changes on re-run | stability under re-execution | Replay engines, which record the first answer. mz-agents relies on prompt-keyed memoization and `check_stable`. |
| S21. Compensation that fails or has an unknown outcome | saga robustness | Open. Worth running for all. |
| S22. S2 and S3 with CDC allowed for everyone | isolates routing code from pipeline cost | mz-agents likely still wins on lines, by less. Inngest with Neon and DBOS with a trigger become short. |
| S23. 1,000,000 waiting cases | storage and hydration | Unknown. mz-agents reports 3 s hydration at 1,000 cases only. |

A balanced set would keep S1 to S8, add at least S9, S11, S14, S15 and S22, and put the operations rows into the same total or drop totals.

## 5. Should more systems be added to `COMPARISON.md`?

Yes. The current three are all "durable program" systems, which is the family the narrow claim is weakest against by construction. The closest competitors to "decisions that track other systems' data, and effects that must not repeat" are elsewhere.

In priority order:

1. **Inngest.** Closest product on the reactivity axis: database-change events without a user-run pipeline (Neon), `waitForEvent` with match expressions for S3, `cancelOn` for the "withdraw on chargeback" half of S2, re-invocation from the top with memoized steps, event idempotency, debounce and rate limits. Expected to score well on S2, S3, S5.
2. **Flink (Flink CDC with keyed state and timers, StateFun, or Flink Agents).** The same architecture class as mz-agents: a dataflow engine ingesting CDC, exactly-once state, event-time timers, stateless remote functions. It lacks the effect gate and ownership model. It is the honest baseline for "what does Materialize add over a stream processor". [M https://nightlies.apache.org/flink/flink-cdc-docs-stable/]
3. **Temporal plus Debezium (S22 variant).** What a Temporal shop would actually build. Without it, S2 measures the benchmark rule, not the frameworks.
4. **Camunda 8.** Conditional events, declared compensation and process instance migration are the BPMN answers to S3, S7 and S8. Large installed base in exactly the "business process with human approval" domain of the scenarios.
5. **DBOS with a trigger (S22 variant), TypeScript and Python.** Same Postgres, `dbos.send_message` from a trigger.
6. **AWS Lambda durable functions or Step Functions.** For the "effects that must not repeat" half: explicit at-most-once steps, and Standard workflows' exactly-once executions.
7. **Convex.** The only shipping system with read-set-driven re-execution. It does not see external databases, so it loses S2 as written, but it is the right comparison for the execution model in the paper.
8. **Dagster.** For S3-like "wait until upstream data is in a state", at asset grain.
9. **LangGraph and one integration (Pydantic AI or OpenAI Agents SDK on Temporal).** The title says "agents". S5 should be compared against what agent builders actually use. LangGraph's node restart on resume is also a useful contrast with body re-execution.

For the paper itself, sections 2 and 8 need at minimum Restate, DBOS, Inngest, Step Functions, a BPMN engine, StateFun, Beldi and Boki, Olive, STM `retry`, build systems, Quicksand, GSM, DDlog or BOOM, the DBOS papers and the CIDR 2026 paper.

## 6. Recommended new references

Numbering continues from the paper's [15]. Format matches the existing list. Tags as above; fix [M] entries against the source before use.

**Durable execution and workflow systems**

[16] Restate GmbH. Restate documentation. https://docs.restate.dev/. [V] Cite in sections 1, 2, 8.

[17] DBOS Inc. DBOS Transact documentation. https://docs.dbos.dev/. [V] Sections 2, 8.

[18] A. Skiadopoulos, Q. Li, P. Kraft, K. Kaffes, D. Hong, S. Mathew, D. Bestor, M. Cafarella, V. Gadepally, G. Graefe, J. Kepner, C. Kozyrakis, T. Kraska, M. Stonebraker, L. Suresh, and M. Zaharia. DBOS: a DBMS-oriented operating system. *Proceedings of the VLDB Endowment*, 15(1), 2021. https://stanford.edu/~kkaffes/papers/dbos.pdf. [V title and venue; M author list] Section 5.4 and 8.

[19] M. Stonebraker, X. Zhou, P. Kraft, and Q. Li. Consistency and correctness in data-oriented workflow systems. In *CIDR*, 2026. https://vldb.org/cidrdb/2026/consistency-and-correctness-in-data-oriented-workflow-systems.html. [V] Section 8, sagas and transactions.

[20] Q. Li, P. Kraft, M. Cafarella, C. Demiralp, G. Graefe, C. Kozyrakis, M. Stonebraker, L. Suresh, and M. Zaharia. Transactions make debugging easy. In *CIDR*, 2023. https://arxiv.org/abs/2212.14161. [V title; M author list] Section 5.4.

[21] S. Burckhardt, B. Chandramouli, C. Gillum, D. Justo, K. Kallas, C. McMahon, C. S. Meiklejohn, and X. Zhu. Netherite: efficient execution of serverless workflows. *Proceedings of the VLDB Endowment*, 15(8):1591-1604, 2022. https://www.vldb.org/pvldb/vol15/p1591-burckhardt.pdf. [V] Section 8.

[22] Amazon Web Services. AWS Step Functions developer guide; Lambda durable functions. https://docs.aws.amazon.com/step-functions/latest/dg/choosing-workflow-type.html , https://docs.aws.amazon.com/lambda/latest/dg/durable-basic-concepts.html. [V] Sections 1, 8.

[23] Inngest Inc. Inngest documentation. https://www.inngest.com/docs. [V] Section 8, step memoization and database-change events.

[24] Camunda. Camunda 8 documentation: conditional events, compensation events. https://docs.camunda.io/docs/components/modeler/bpmn/conditional-events/. [V] Section 8.

[25] OASIS. Web Services Business Process Execution Language version 2.0. 2007. http://docs.oasis-open.org/wsbpel/2.0/OS/wsbpel-v2.0-OS.html. [M] Section 3.8 and 8.

[26] Apache Software Foundation. Stateful Functions 2.0: an event-driven database on Apache Flink. 2020. https://flink.apache.org/2020/04/07/stateful-functions-2.0-an-event-driven-database-on-apache-flink/. [V] Section 5.6 and 8.

[27] K. Psarakis, G. Christodoulou, G. Siachamis, M. Fragkoulis, and A. Katsifodimos. Styx: transactional stateful functions on streaming dataflows. *Proceedings of the ACM on Management of Data*, 3(3), article 226, 2025. https://arxiv.org/abs/2312.06893. [V] Section 8.

[28] P. A. Bernstein, S. Bykov, A. Geller, G. Kliot, and J. Thelin. Orleans: distributed virtual actors for programmability and scalability. Microsoft Research MSR-TR-2014-41, 2014. https://www.microsoft.com/en-us/research/publication/orleans-distributed-virtual-actors-for-programmability-and-scalability/. [M] Section 8.

[29] LangChain. LangGraph durable execution. https://docs.langchain.com/oss/python/langgraph/durable-execution. [V] Section 8, agents.

**Exactly-once effects and idempotency**

[30] S. Setty, C. Su, J. R. Lorch, L. Zhou, H. Chen, P. Patel, and J. Ren. Realizing the fault-tolerance promise of cloud storage using locks with intent. In *OSDI*, pages 501-516, 2016. https://www.usenix.org/conference/osdi16/technical-sessions/presentation/setty. [V] Section 3.7.

[31] H. Zhang, A. Cardoza, P. B. Chen, S. Angel, and V. Liu. Fault-tolerant and transactional stateful serverless workflows. In *OSDI*, 2020. https://www.usenix.org/conference/osdi20/presentation/zhang-haoran. [V title; M authors and URL] Section 3.7 and 8.

[32] Z. Jia and E. Witchel. Boki: stateful serverless computing with shared logs. In *SOSP*, 2021. https://dl.acm.org/doi/10.1145/3477132.3483541. [V title; M URL] Section 8.

[33] G. Ramalingam and K. Vaswani. Fault tolerance via idempotence. In *POPL*, pages 249-262, 2013. https://www.microsoft.com/en-us/research/publication/fault-tolerance-via-idempotence/. [V] Section 3.7.

[34] S. Qi, X. Liu, and X. Jin. Halfmoon: log-optimal fault-tolerant stateful serverless computing. In *SOSP*, 2023. https://doi.org/10.1145/3600006.3613154. [V title and DOI; M authors] Section 8.

[35] C. Gray and D. Cheriton. Leases: an efficient fault-tolerant mechanism for distributed file cache consistency. In *SOSP*, 1989. https://doi.org/10.1145/74850.74870. [M] Section 3.7, owner token.

**Sagas, compensation and guesses**

[36] P. Helland and D. Campbell. Building on quicksand. In *CIDR*, 2009. https://arxiv.org/abs/0909.1788. [V] Sections 3.6 and 3.7.

[37] J. Gray. The transaction concept: virtues and limitations. In *VLDB*, 1981. [M, no URL checked] Section 2.

[38] H. F. Korth, E. Levy, and A. Silberschatz. A formal approach to recovery by compensating transactions. In *VLDB*, 1990. [M, no URL checked] Section 3.8.

[39] MassTransit. Routing slips (Courier). https://masstransit.io/documentation/concepts/routing-slips. [V] Section 3.8.

**Reactive re-execution and read-set validation**

[40] T. Harris, S. Marlow, S. Peyton Jones, and M. Herlihy. Composable memory transactions. In *PPoPP*, 2005. https://www.cs.tufts.edu/~nr/cs257/archive/tim-harris/composable.pdf. [V] Sections 2, 3.3, 3.4.

[41] A. Mokhov, N. Mitchell, and S. Peyton Jones. Build systems a la carte. *Proceedings of the ACM on Programming Languages*, 2(ICFP), article 79, 2018. https://www.microsoft.com/en-us/research/uploads/prod/2018/03/build-systems-a-la-carte.pdf. [V] Sections 3.3, 3.5.

[42] U. A. Acar. Self-adjusting computation. PhD thesis, Carnegie Mellon University, 2005. https://www.cs.cmu.edu/~rwh/students/acar.pdf. [M] Section 8.

[43] R. Hull, E. Damaggio, F. Fournier, M. Gupta, F. Heath, S. Hobson, M. Linehan, S. Maradugu, A. Nigam, P. Sukaviriya, and R. Vaculin. Introducing the Guard-Stage-Milestone approach for specifying business entity lifecycles. In *WS-FM 2010*, LNCS 6551, 2011. https://doi.org/10.1007/978-3-642-19589-1_1. [V title and DOI; M author list] Section 8.

[44] B. Burns, B. Grant, D. Oppenheimer, E. Brewer, and J. Wilkes. Borg, Omega, and Kubernetes. *ACM Queue*, 14(1), 2016. https://queue.acm.org/detail.cfm?id=2898444. [M] Sections 3.6, 8.

[45] Convex. How Convex works; optimistic concurrency control. https://docs.convex.dev/database/advanced/occ. [V] Section 8.

[46] Red Hat. Inference and truth maintenance in the decision engine. https://docs.redhat.com/en/documentation/red_hat_decision_manager/7.13/html/developing_decision_services_in_red_hat_decision_manager/inference-and-truth-maintenance_decision-engine. [V] Section 3.6. Pair with J. Doyle, A truth maintenance system, *Artificial Intelligence*, 12(3), 1979 [M].

**Declarative and incremental engines**

[47] M. Budiu, T. Chajed, F. McSherry, L. Ryzhyk, and V. Tannen. DBSP: automatic incremental view maintenance for rich query languages. *Proceedings of the VLDB Endowment*, 16(7), 2023. https://arxiv.org/abs/2203.16684. [V title and arXiv; M full author list and issue] Section 2, 8.

[48] L. Ryzhyk and M. Budiu. Differential Datalog. In *Datalog 2.0*, 2019. See also https://benpfaff.org/papers/full-stack-sdn.pdf for its use in a control plane. [V second URL; M first entry] Section 5.4.

[49] P. Alvaro, T. Condie, N. Conway, K. Elmeleegy, J. M. Hellerstein, and R. Sears. BOOM Analytics: exploring data-centric, declarative programming for the cloud. In *EuroSys*, 2010. https://dl.acm.org/doi/10.1145/1755913.1755937. [M] Section 5.4.

[50] A. Thomson, T. Diamond, S.-C. Weng, K. Ren, P. Shao, and D. J. Abadi. Calvin: fast distributed transactions for partitioned database systems. In *SIGMOD*, 2012. http://cs.yale.edu/homes/thomson/publications/calvin-sigmod12.pdf. [M] Section 3.9 or 8.

[51] T. Akidau et al. The dataflow model. *Proceedings of the VLDB Endowment*, 8(12), 2015. https://www.vldb.org/pvldb/vol8/p1792-Akidau.pdf. [M] Section 3.9.

[52] A. Cheung, N. Crooks, J. M. Hellerstein, and M. Milano. New directions in cloud programming. In *CIDR*, 2021. https://www.cidrdb.org/cidr2021/papers/cidr2021_paper16.pdf. [M] Section 8.

## 7. Concrete edits, smallest first

1. Scope the abstract and section 1 to "replay-based" systems (M1) and correct the versioning sentence (M2).
2. Fix the at-most-once paragraph and the Temporal S1 email activity (M3).
3. Reword the three "no CDC" sentences and the DBOS "blind" sentences (M4, M5, M6).
4. Either measure S6 on another framework or drop "a replaying framework's seconds" (M7).
5. Add references [16] to [52] as appropriate; at minimum [16], [17], [19], [30], [31], [36], [40], [41], [43].
6. Rewrite section 8 so each mechanism names its ancestor and then states the delta. Section 3 "Summary of novelty" above is a starting outline.
7. Run Restate and DBOS S1 to S7 for real, normalize the line counts, and add S22 (CDC allowed for all) before publishing any totals.
8. Add Inngest and a Flink baseline to `comparisons/`.
