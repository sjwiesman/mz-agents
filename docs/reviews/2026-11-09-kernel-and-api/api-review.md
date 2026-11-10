# mz-agents API review

Scope: the public SDK, features and developer experience. Engine correctness is out of scope. Every claim about mz-agents is labeled as verified in code (with a file and line) or as designed but not built. Paths are relative to /Users/sjwiesman/mz-agents.

## 1. Verdict

1. mz-agents is the best of the systems reviewed at one thing: decisions that must stay consistent with data other teams write. S2 and S3 need no poller in mz-agents and a hand-built poller in Temporal, Restate and DBOS.
2. Its effect gate is the second real asset. Business-key identity, at-most-once for non-idempotent targets and cross-case dedup have no equivalent in the systems compared.
3. It is not the best durable execution system today, and the reason is one gap: nothing a case does ever becomes a fact. Every read stays a premise until the case finishes, so paid refunds can be re-decided, chat turns need a case each, and loops are quadratic.
4. The second gap is a plain bug. Action results are discarded, which breaks S3 and S7.
5. The developer experience is behind every competitor: about 28 concepts, no single-process dev mode, no in-memory test, compressed rather than faked time, no UI, a client that cannot wait for a result.
6. The fix does not require becoming Temporal. One body function that stays reactive, plus called steps that are fixed once they return, gives both halves with about 13 concepts.
7. Most of that API can ship as SDK work over mechanisms that already exist: child cases, finish, race keys. The engine changes that matter are small: an outbox result column, automatic undo, a deadlines table.
8. With it, S1, S3, S4, S7 and S8 reach difficulty 1, and S2, S5 and S6 reach 2. S5 and S6 stay behind Restate and DBOS on latency per step, not on code.
9. The claim "S8 is already won" in the prior material is overstated. A rollout today can silently re-ask models and reverse committed work, and nothing shows that before it happens.
10. Footprint, request-path latency, single-runtime scale and maturity are conceded. The honest position is "best for data-reactive decisions and effects that must not repeat", not "best durable execution system".

## 2. Feature comparison

Labels for mz-agents: **V** = verified in code at the cited place, **D** = designed in the paper or a plan, not built. Sources for other systems are numbered and listed under the table. Claims about Temporal, Restate and DBOS that cite `comparisons/` come from the S1 to S7 code.

| Area | mz-agents today | Temporal | Restate | DBOS | Others |
|---|---|---|---|---|---|
| Authoring flow, local state | Static chain of steps, each re-run from the top against a snapshot. No state across waits. **V** declarations.py:554, ctx.py:1-16 | Deterministic code replayed against event history, locals survive [T1] | Journaled handlers, replay skips completed steps [R1] | Checkpointed steps, workflow must be deterministic [D1] | Inngest memoizes by step ID and re-invokes the handler [I1]. Durable Functions replays from the start [A1]. LangGraph restarts the whole node on resume [L1]. Golem records at the WASM boundary, no annotations [G1] |
| Waits, timers, races | Sleep, approval, child, effect outcome. Timeout only on approval and confirmed. No general race. **V** ctx.py:574, 657, 732. Row change wakes a waiting step with no poll. **V** comparisons/mz_agents/s3_delivery_wait.py:74-82 | Durable timers, signals, updates, `wait_condition` with timeout [T2] | `sleep`, awakeables, promises, `select` [R2] | `sleep`, `recv` with timeout, `wait_first` [D2][D3] | Inngest and Cloudflare `waitForEvent` with timeout [I2][C1]. Durable Functions timers capped at six days in Python and JS [A2] |
| Children, fan-out | Shared child by (workflow, key), `ctx.all`. No child timeout, a failed child blocks the parent. **V** ctx.py:605-624 | Child workflows with parent close policy [T3]. Cannot join a running ID (comparisons/temporal/s4_shared_review.py:1-10) | `gather`, `select`, calls and sends between services [R3] | Queues with concurrency, rate limit, dedup, priority [D3] | Hatchet `aio_run_many` [H1]. Cloudflare parent does not wait for a child [C2] |
| Effects, idempotency, results | Effects keyed by business key, one admission per effect ID, idempotency class, settle, budget, conflict hold. **V** declarations.py:301-343. Result discarded. **V** tables.sql:66-76 | Activity retried per policy, may run more than once [T4]. Result returned | `ctx.run` result journaled, retried until success or terminal error [R4] | Steps at least once, never re-run once checkpointed [D4] | Inngest: a step can succeed before its result is saved [I1]. Durable Functions activities at least once [A3]. Golem exactly once per idempotency key at the invocation level [G1] |
| Compensation | `revisit` handler when a step stops declaring a committed effect, unordered. Does not fit a saga. **V** declarations.py:577, comparisons/mz_agents/s7_trip_saga.py:9-12 | Hand-written in Python [T5] | Hand-written list [R5] | Hand-written (comparisons/dbos/s7_trip_saga.py) | Cloudflare has a `rollback` option on `step.do`, run in reverse [C3]. Golem has transaction helpers in the SDK [G2] |
| Long-lived entities, chat | Events re-read as a full list, a case per turn as a workaround. **V** ctx.py:507-513, comparisons/mz_agents/s5_agent_loop.py:14-19 | Continue-as-new, history terminates at 51,200 events or 50 MB [T6][T7] | Virtual Objects: keyed state, one writer per key [R6] | Partitioned queue, history from previous output (comparisons/dbos/s5_agent_loop.py) | Durable Entities [A3]. Golem agents, one call at a time [G3]. Inngest 1,000 steps per run [I3]. Cloudflare 10,000 steps on paid [C4] |
| Versioning | Rollout row per workflow, canary, drain. A moved case re-runs on the new code. **V** client.py:177-186, one test at tests/e2e/test_rollout_e2e.py:30 | `patched`, Worker Versioning [T8] | Immutable deployments, a request starts and ends on one version [R7] | `patch`, application version, recovery only for the matching version, fork [D5][D6] | Inngest: changed step IDs run fresh [I4]. Golem: auto update replays and fails on divergence, or manual snapshot [G4]. Durable Functions has orchestration versioning [A4] |
| Observability, operator tooling | SQL views: `due`, `held`, `conflicts`, `orphans`, `stuck_effects`, `approvals`. **V** runtime/sql/views. CLI has `sql`, `deploy`, `maintain`, `reset`, `serve`, `run` only. **V** cli.py:176-207. No UI. Superseded runs are deleted, so there is no durable history | UI, visibility store, search attributes [T9] | SQL introspection, CLI, UI [R8] | `list_workflows`, fork, rewind, CLI, Console [D6] | Inngest dev server UI [I5]. Golem oplog viewer and revert [G5]. LangGraph state history and time travel [L2][L3] |
| Testing | `Simulation` on a real Materialize with fault injection and restart. **V** testing.py:302, 400, 407. Time compressed 1/600 by default, so 7 days is about 17 minutes. **V** testing.py:322 | Time-skipping environment, replayer [T10] | Test harness on Testcontainers [R9] | pytest fixture, SQLite allowed [D7] | Inngest test engine [I6]. Cloudflare vitest support [C5] |
| Deployment footprint | Materialize, CDC per table read, a runtime, an endpoint. One runtime per schema. **V** paper section 6.1 item 2, runtime.py:81-90 | Server services, persistence store, visibility store, workers [T11] | Single binary, no external dependencies [R10] | Library plus Postgres [D1] | Inngest single binary with SQLite [I7]. Hatchet engine, API, Postgres [H2]. Cloudflare managed only. Golem single process or cluster [G6] |
| Reacting to data without polling | Native. A read is the subscription. **V** comparisons/mz_agents/s2_chargeback.py | None found. S2 polls (comparisons/temporal/s2_chargeback.py:1-12) | None found. S2 polls (comparisons/restate/s2_chargeback.py) | Cron schedules. S2 polls (comparisons/dbos/s2_chargeback.py) [D8] | Inngest and Hatchet trigger on events someone sends, not on table changes [I8][H3] |
| Concepts to learn | About 28 | About 14 | About 9 | About 8 | see section 3.5 |

Sources.
T1 https://docs.temporal.io/workflow-definition · T2 https://docs.temporal.io/develop/python/message-passing and https://docs.temporal.io/develop/python/timers · T3 https://docs.temporal.io/develop/python/child-workflows · T4 https://docs.temporal.io/encyclopedia/retry-policies · T5 https://docs.temporal.io/design-patterns/saga-pattern · T6 https://docs.temporal.io/develop/python/continue-as-new · T7 https://docs.temporal.io/cloud/limits · T8 https://docs.temporal.io/develop/python/versioning · T9 https://docs.temporal.io/visibility · T10 https://docs.temporal.io/develop/python/testing-suite · T11 https://docs.temporal.io/temporal-service
R1 https://docs.restate.dev/concepts/durable_execution · R2 https://docs.restate.dev/develop/python/external-events and https://docs.restate.dev/develop/python/durable-timers · R3 https://docs.restate.dev/develop/python/concurrent-tasks · R4 https://docs.restate.dev/develop/python/durable-steps · R5 https://docs.restate.dev/guides/sagas · R6 https://docs.restate.dev/concepts/services · R7 https://docs.restate.dev/services/versioning · R8 https://docs.restate.dev/services/introspection · R9 https://docs.restate.dev/develop/python/testing · R10 https://docs.restate.dev/installation
D1 https://docs.dbos.dev/architecture · D2 https://docs.dbos.dev/python/tutorials/workflow-communication · D3 https://docs.dbos.dev/python/tutorials/queue-tutorial · D4 https://docs.dbos.dev/python/tutorials/workflow-tutorial · D5 https://docs.dbos.dev/python/tutorials/upgrading-workflows · D6 https://docs.dbos.dev/python/tutorials/workflow-management · D7 https://docs.dbos.dev/python/tutorials/testing · D8 https://docs.dbos.dev/python/tutorials/scheduled-workflows
I1 https://www.inngest.com/docs/learn/how-functions-are-executed · I2 https://www.inngest.com/docs/features/inngest-functions/steps-workflows/wait-for-event · I3 https://www.inngest.com/docs/usage-limits/inngest · I4 https://www.inngest.com/docs/learn/versioning · I5 https://www.inngest.com/docs/dev-server · I6 https://www.inngest.com/docs/reference/testing · I7 https://www.inngest.com/docs/self-hosting · I8 https://www.inngest.com/docs/features/events-triggers
A1 https://learn.microsoft.com/en-us/azure/azure-functions/durable/durable-functions-orchestrations · A2 https://learn.microsoft.com/en-us/azure/azure-functions/durable/durable-functions-timers · A3 https://learn.microsoft.com/en-us/azure/azure-functions/durable/durable-functions-types-features-overview · A4 https://learn.microsoft.com/en-us/azure/azure-functions/durable/durable-functions-versioning
C1 https://developers.cloudflare.com/workflows/build/events-and-parameters/ · C2 https://developers.cloudflare.com/workflows/build/trigger-workflows/ · C3 https://developers.cloudflare.com/workflows/build/workers-api/ · C4 https://developers.cloudflare.com/workflows/reference/limits/ · C5 https://developers.cloudflare.com/workflows/reference/changelog/
H1 https://docs.hatchet.run/home/child-spawning · H2 https://docs.hatchet.run/home/architecture · H3 https://docs.hatchet.run/v1/events
L1 https://docs.langchain.com/oss/python/langgraph/interrupts · L2 https://docs.langchain.com/oss/python/langgraph/checkpointers · L3 https://docs.langchain.com/oss/python/langgraph/use-time-travel
G1 https://learn.golem.cloud/v1.6/concepts/durable-execution · G2 https://learn.golem.cloud/v1.6/develop/transactions · G3 https://learn.golem.cloud/v1.6/concepts/agents · G4 https://learn.golem.cloud/v1.6/develop/updating · G5 https://learn.golem.cloud/v1.6/debug · G6 https://learn.golem.cloud/v1.6/deploy/modes

Not confirmed from a fetched page: what Cloudflare Workflows does to in-flight instances on a new deploy, Hatchet versioning and testing, LangGraph versioning.

### Commentary

**Authoring.** mz-agents and LangGraph are the two systems where a resume re-executes user code that may decide differently. LangGraph restarts the interrupted node [L1]. mz-agents restarts the whole step on any changed read. Every other system replays to the same decisions. That is the source of both the reactive strength and the DX tax. Golem is the opposite extreme: no annotations at all [G1].

**Waits.** The competitors are stronger on waits that someone resolves by calling in: Temporal updates with validators, Restate awakeables, `waitForEvent`. mz-agents is stronger on waits that data resolves. It lacks the small things: a timeout on every wait, first-of, and a child failure the parent can catch. These are cheap.

**Effects.** The others give at-least-once and tell the author to be idempotent [D4][A3][I1]. mz-agents is the only one that makes the delivery class a declaration and refuses to resend a non-idempotent call. This is worth keeping exactly as it is. The missing result is the only defect.

**Compensation.** Cloudflare's `rollback` on `step.do` [C3] and Golem's transactions [G2] are the designs to copy: undo is declared next to the thing it undoes. mz-agents' `revisit` is more general and harder to use. Copy the declared form.

**Entities.** Restate's Virtual Object is the best fit for chat in the scenarios (34 lines, comparisons/restate/s5_agent.py). mz-agents should copy the shape later, not first, because an entity needs settled work underneath it.

**Versioning.** Every replay system pins in-flight work to old code or asks for patches [T8][R7][D5]. Golem's auto update fails on divergence [G4]. mz-agents can move waiting cases to new code with no replay rule. That is a real advantage, but it is unproven beyond one test, and it has its own failure mode: new code that decides differently withdraws or reverses work. See S8.

**Observability.** The SQL views are a better substrate than any competitor has. Restate comes closest with SQL introspection [R8]. But a substrate is not a tool. There is no `why is this case waiting` command and no timeline. Also, superseded runs are deleted by maintenance (paper section 5.8), so the engine cannot answer "what did this case do last week". Temporal's history and Golem's oplog can.

**Testing.** Temporal's time skipping [T10] is the bar. mz-agents cannot fake `mz_now()` on stock Materialize, so it should lean on what the others cannot do: a step is a pure function of its request, so one run can be tested in memory with no engine.

**Footprint.** DBOS and Restate win and will keep winning [D1][R10].

## 3. The proposed API

Every item in this section is **designed here, not built**, unless it cites a file.

### 3.1 The model an author learns

Four sentences.

1. A workflow is one function, the **body**. It re-runs from the top whenever something it read changes, and what its latest run declares is what the case wants.
2. A **step** is a function the body calls. It is live while it runs and fixed once it returns: its reads, answers and result stay as they were.
3. An **effect** goes through the gate once, under its business key, and returns its result. If the body stops wanting a committed effect, its declared undo runs.
4. Returning from the body ends the case.

The split an author keeps in mind: **the body decides whether work is still wanted, a step fixes how it was done.** Code in the body is the reactive part. Code in a step is the durable-execution part that a Temporal, Restate or DBOS user already knows.

### 3.2 Concepts and signatures

```python
# Declaring
wf = Workflow("refund", cases=None)             # cases="schema.relation": a row starts a case, its retraction cancels it
orders = view("support.orders", key="order_id", row=Order)      # typed. Columns are Order's fields
policy = view("support.refund_policy", row=Policy)              # single row

@wf.run                                          # exactly one per workflow
async def body(ctx: Ctx, input: In) -> Out: ...

@wf.step                                         # called as: await ctx.step(fn, *args, key=None, timeout=None)
async def fn(ctx: Ctx, *args) -> T: ...

@tool(name, version="1", retry=Retry(...))
async def t(*args) -> T: ...

@action(name, key="order_id" | (...), idempotent=timedelta | None, retry=Retry(...), settle=timedelta(0),
        permanent=(PermanentFailure,),           # exception types that mean a refusal
        undo=other_action, undo_args=lambda args, result: ...,
        retain=timedelta | None,                 # how long the identity deduplicates
        budget=..., on_conflict="hold" | "first")
async def a(args: A, idempotency_key: str) -> R: ...

# Inside the body or a step
ctx.read(view, key=None, fields=None) -> Row | None        # a premise
ctx.get(view, key=None, fields=None) -> Row                # the same, and waits for the row if it is missing
await ctx.until(view, key, predicate, timeout=None) -> Row | None    # None on timeout
await ctx.model(prompt, output=T, key=None)                # key= memoizes by name instead of by prompt text
await ctx.tool(tool, *args, fresh_for=None, timeout=None)
await ctx.approval(name, show=, material=, queue=, timeout=)
await ctx.act(action, args, timeout=None) -> R             # declare, wait, return the result. Not awaited: fire and forget
await ctx.step(fn, *args, key=None, timeout=None) -> T
await ctx.child(workflow, key, input, timeout=None, retain=None) -> T    # shared by key. Raises ChildFailed
await ctx.sleep(duration, name=None) / ctx.sleep_until(when, name=None)
ctx.events(name) -> list                                   # a premise
await ctx.signal(name, timeout=None) -> payload            # the first event of that name
await ctx.all(*waits) / await ctx.first(*waits) -> (index, value)
async for it in ctx.each(name, items, init=state): ...     # one settled iteration per item, it.state carried
async for it in ctx.loop(name, init=state): ...            # settled iterations until it.stop()
await ctx.undo()                                           # compensate this case's committed effects, newest first
ctx.now, ctx.key, ctx.log(...)

# Application side
h = client.start(wf, key, input)          # idempotent on key, returns a handle
h.result(timeout=None); h.send(name, payload); h.cancel(); h.describe()
client.approvals(queue); client.respond(req, "approved", approver=...)
client.rollout(wf, to="v2", plan=True) -> RolloutPlan

# Tests
run = run_step(fn, *args, rows={...}, answers={...}, now=...)    # in memory, one run, no engine
check_stable(wf, input, world)                                    # re-runs after its own effects, asserts the same declarations
with Simulation(wf, ...) as sim: ...                              # the real engine, as today
```

### 3.3 What is removed from today's surface

| Removed | Verified today at | Replaced by |
|---|---|---|
| `@wf.step(after=)` chain, one root | src/mz_agents/sdk/declarations.py:554-575 | one body that calls steps |
| `ctx.finish()` | src/mz_agents/sdk/ctx.py:749 | returning from the body |
| `EffectHandle` plus `ctx.confirmed` | src/mz_agents/sdk/ctx.py:674, 732 | `await ctx.act` returns the result |
| `@wf.revisit` in getting-started docs | src/mz_agents/sdk/declarations.py:577 | `undo=` on the action. `revisit` stays as an escape hatch |
| `@wf.on_effect_failed` | src/mz_agents/sdk/declarations.py:603 | `try/except EffectFailed` around `await ctx.act` |
| `Writes` as a correctness requirement | src/mz_agents/sdk/declarations.py:172, and the warning at src/mz_agents/sdk/ctx.py:695-701 | decide in a step, act in the body. `Writes` stays as an advanced prediction for other cases |
| `need()` helper each example defines | comparisons/mz_agents/s1_refund.py:81 | `ctx.get` |
| `wf.view(..., columns=)` plus `into=` projections | src/mz_agents/sdk/declarations.py:525 | typed `view(..., row=)` |
| try/except wrappers that map refusals to `PermanentError` | comparisons/mz_agents/s1_refund.py:97-101 | `permanent=` on the action |

### 3.4 Engine mechanism and cost of each part

| Part | Mechanism | Engine change or SDK-only |
|---|---|---|
| Body plus called steps | A step is a child case keyed `<case>/<step>#<key>` whose return finishes it. Child cases, shared results and finish exist today (src/mz_agents/runtime/sql/views/02_cases.sql:58-63, 101-103). S5 already uses this by hand (comparisons/mz_agents/s5_agent_loop.py:71-78) | **SDK-only** for the first cut. The SDK derives the child workflows, as it already derives check and handler workflows (src/mz_agents/sdk/virtual.py). Engine seals (the `ctx.phase` design in docs/ideas) later make it one run instead of several |
| Args drift check (`StepInputChanged`) | SDK stores a hash of the args beside the step result and compares | SDK-only |
| Return ends the case | SDK sets `finished` when the body returns | SDK-only. Needs the validated finish from the review-fixes plan to be safe (designed, not built: no `finishes` table in src/mz_agents/runtime/sql/tables.sql) |
| `await ctx.act` returns a result | `outbox.result` column, carried in `outcome:<effect_id>` | **Engine, small** |
| `undo=` and `ctx.undo()` | `ctx.undo()` declares each undo effect in reverse declaration order, one at a time, using recorded results | SDK-only once results exist |
| Automatic undo of an orphan, and on cancel | An `undo` arm next to the `revisit` arm of `cases`, an `undone` outbox state that releases the claim, `EffectUndone` raised on re-declare | **Engine, medium** |
| `ctx.until` | A read plus a named sleep, as S3 does by hand (comparisons/mz_agents/s3_delivery_wait.py:74-82) | SDK-only |
| Timeouts on child, step, tool, signal | The race key already takes any key as its reference (src/mz_agents/sdk/ctx.py:420-423) | SDK-only |
| `ctx.first` | Winner must not flip when a later key arrives. Needs `since` ordering exposed to the step, or a recorded winner | Engine, small |
| Child failure propagates | Parent reads a `failed:case:` key | Engine, small |
| Deadlines kept across every earlier run | A `deadlines` table. Today they carry only from the previous run (src/mz_agents/runtime/invoker.py:120-131) | Engine, small |
| `ctx.each`, `ctx.loop` | First cut: one child per iteration, state passed as input. Cost per message stays linear in the number of iterations | SDK-only first, then seals and an events tail key for constant cost (**engine, medium**) |
| `ctx.model(key=)` | Fingerprint from the key instead of the prompt | SDK and protocol, small |
| `retain=` on actions and children | An epoch in the identity | Engine, medium |
| `on_conflict="first"` | A policy column read by `candidates` | Engine, small |
| `client.start` handle, `result(timeout)`, `describe` | `SUBSCRIBE` on `case_results`, queries over `latest`, `held`, `approvals`, `open_calls` | SDK-only |
| `run_step`, `check_stable` | The endpoint is a pure function of its request (src/mz_agents/sdk/invoke.py). The harness builds the request from dicts | SDK-only |
| `rollout(plan=True)` | The runtime invokes the new endpoint with each waiting run's recorded snapshot, records nothing, and diffs the declarations against the recorded intents | Runtime-only |
| `mz-agents dev` | Runtime and endpoint in one process, starts a local Materialize container if `MZ_URL` is unset, deploys, reloads on change | Runtime-only, allowed by the constraints |

### 3.5 Concept count

Counted as the nouns a new user must hold to write S1 correctly, then the extra ones for S2 to S7.

| System | To write S1 | Full set used in S1 to S7 | Source |
|---|---|---|---|
| DBOS | 4: workflow, step, send/recv, workflow ID | about 8: adds queue, dedup ID, attributes, scheduled, application version | comparisons/dbos/*.py |
| Restate | 5: workflow, `ctx.run`, promise, select, sleep | about 9: adds virtual object, state, delayed send, deployment | comparisons/restate/*.py |
| Temporal | 7: workflow, activity, determinism sandbox, update, timer, retry policy, task queue | about 14: adds signal, query, search attribute, heartbeat, continue-as-new, patch, child, signal-with-start | comparisons/temporal/*.py |
| mz-agents today | 13: workflow, case, step chain, view, premise and re-run, model memo, approval and material, action, effect key, settle, idempotency class, confirmed, finish | about 28, listed in the pass 1 assessment | src/mz_agents/sdk/__init__.py:45-58 |
| mz-agents proposed | 7: workflow body, step, view read, model, approval, action with key, the live-versus-fixed rule | about 13: adds tool, child, undo, each/loop, signal, settle, rollout | this section |

The proposed count is still above DBOS. The gate (key, idempotency class, undo) is three concepts the others do not have, and they are the price of at-most-once and cross-case dedup. I would not cut them.

## 4. S1 to S8 under the proposed API

All code in this section is **designed here, not built**. Difficulty uses the COMPARISON.md scale: 1 trivial, 5 needs infrastructure the framework lacks.

Shared declarations:

```python
orders  = view("support.orders", key="order_id", row=Order)
pay     = view("payments.payment_state", key="order_id", row=PaymentState)
policy  = view("support.refund_policy", row=Policy)
ships   = view("support.shipments", key="tracking_no", row=Shipment)
DAY     = timedelta(hours=24)

@action("payments.reverse_refund", key="order_id", idempotent=DAY, retry=Retry(5))
async def reverse_refund(a: Refund, idem: str) -> None:
    await payments.reverse_refund(a.order_id, a.amount_cents, idem)

@action("payments.refund", key="order_id", idempotent=DAY, retry=Retry(5), settle=timedelta(seconds=30),
        permanent=(PermanentFailure,), undo=reverse_refund)
async def refund(a: Refund, idem: str) -> None:
    await payments.refund(a.order_id, a.amount_cents, idem)

@action("mail.send", key=("ref", "purpose"))     # not idempotent: at most once, doubt goes to an operator
async def send_mail(m: Email, idem: str) -> None:
    await mail.send(m.customer_id, m.subject, m.body)
```

### S1. Refund with approval

```python
wf = Workflow("refund")

@wf.step
async def choose(ctx: Ctx, t: Ticket) -> Remedy:
    order, state = ctx.get(orders, t.order_id), ctx.get(pay, t.order_id)
    remedy = await ctx.model(remedy_prompt(t, order, state), output=Remedy)
    if remedy.kind == "refund" and remedy.amount_cents > ctx.get(policy).auto_limit_cents:
        d = await ctx.approval("refund", show={"order_id": t.order_id, "amount_cents": remedy.amount_cents},
                               queue="refunds", timeout=timedelta(hours=4))
        if d.outcome != "approved":
            return Remedy(kind="reply_only")
    return remedy

@wf.run
async def ticket(ctx: Ctx, t: Ticket) -> str:
    remedy = await ctx.step(choose, t)
    outcome = "reply_only"
    if remedy.kind == "refund":
        try:
            await ctx.act(refund, Refund(t.order_id, remedy.amount_cents))
            outcome = "refunded"
        except EffectFailed:
            outcome = "refund_failed"
    ctx.act(send_mail, outcome_mail(t, outcome, remedy))
    return outcome
```

- **Difficulty 1.** About 22 lines, the same shape as the DBOS version.
- **Mechanism.** `choose` is a settled step (child case plus finish, SDK-only). The result of `ctx.act` needs `outbox.result` (engine, small). The model may now see `refunded_cents`, because `choose` is fixed before the refund happens. The own-writes hazard is gone by structure.
- **Against the best competitor (DBOS, 1).** Equal on code. Better on the approval queue, which is built in, and on the mail, which is at most once. Worse on latency: the refund waits its settle window and a gate round trip.

### S2. React to a chargeback

```python
wf = Workflow("refund_cb")
WINDOW = timedelta(days=120)

@wf.run
async def ticket(ctx: Ctx, t: Ticket) -> str:
    # Live for the life of the case. Everything below is wanted only while this is false.
    if ctx.get(pay, t.order_id, fields=("open_chargeback",)).open_chargeback:
        ctx.act(send_mail, outcome_mail(t, "chargeback"))
        await ctx.sleep(WINDOW, name="watch")
        return "chargeback"
    remedy = await ctx.step(choose, t)          # fixed once chosen: order, policy, model answer, approval
    if remedy.kind != "refund":
        ctx.act(send_mail, outcome_mail(t, "reply_only"))
        return "reply_only"
    await ctx.act(refund, Refund(t.order_id, remedy.amount_cents))
    ctx.act(send_mail, outcome_mail(t, "refunded", remedy))
    await ctx.sleep(WINDOW, name="watch")
    return "refunded"
```

- **Difficulty 2.** Twelve lines of logic and no plumbing, but the author must know that the position of the live read is the rule.
- **What happens.** Flag true before the refund: the body stops calling `choose`, so the step is held and its approval leaves the queue. The refund, if declared, is withdrawn inside its settle window. Flag clears: the body calls `choose` again, the same step resumes, and an answer already given still counts because the request has the same material. Flag true after the refund: the body no longer declares the refund, the refund is an orphan, and its declared undo runs. A policy change after `choose` returned changes nothing, which fixes the hazard noted at comparisons/mz_agents/s2_chargeback.py:99-100.
- **Mechanism.** Live read and withdrawal exist today. Settled step is SDK-only. Automatic undo of an orphan is an engine change (medium). The approval clock surviving a flap needs the deadlines table (engine, small). A flag that clears after the reversal needs the `undone` state so the step sees `EffectUndone` instead of a stale `confirmed`.
- **Against the best competitor.** Nobody is close. The three others score 4 with 127 to 165 lines.

### S3. Wait for a data condition

```python
wf = Workflow("reship")

@wf.run
async def follow_up(ctx: Ctx, c: ReshipCase) -> str:
    tracking_no = await ctx.act(reship, Reship(c.order_id))
    row = await ctx.until(ships, tracking_no, lambda s: s.status == "delivered", timeout=timedelta(days=7))
    purpose = "survey" if row else "apology"
    ctx.act(send_mail, Email(ref=c.ticket_id, purpose=purpose, customer_id=c.customer_id, **TEXT[purpose]))
    return purpose
```

- **Difficulty 1.** Mechanism: action result (engine, small). `ctx.until` is a read plus a sleep (SDK-only). The wait costs one pending run and no process.
- **Against the best competitor.** Best. The others poll.

### S4. Shared review, deduplicated refund

```python
fraud = Workflow("fraud_review")           # keyed by customer

@fraud.run
async def assess(ctx: Ctx, customer_id: str) -> Verdict:
    return await ctx.model(fraud_prompt(customer_id), output=Verdict)

# inside choose(), before the approval:
    if remedy.amount_cents > 20_000:
        verdict = await ctx.child(fraud, t.customer_id, t.customer_id, timeout=timedelta(hours=1),
                                  retain=timedelta(days=1))
        if verdict.risk != "low":
            return Remedy(kind="reply_only")
```

The refund needs no code. Equal `(order_id, amount_cents)` from two tickets is one effect.

- **Difficulty 1.** Mechanism: shared child and effect identity exist today (verified, comparisons/mz_agents/s4_shared_work.py:79-80). Child timeout is SDK-only over the race key. `retain=` needs identity epochs (engine, medium). Without it the verdict is reused forever.
- **Still worse in one respect.** Two tickets whose models pick different amounts for one order become a conflict held for an operator. Restate would refund both. `on_conflict="first"` makes this a choice.

### S5. Agent loop with tools

```python
chat = Workflow("chat")

async def agent(ctx: Ctx, customer_id: str, history: list[ChatMessage]) -> str:
    for _ in range(8):
        m = await ctx.model([SYSTEM, *history], output=ModelTurn)
        if m.answer is not None:
            return m.answer
        if m.tool == "lookup_order":
            row = ctx.read(orders, m.tool_arg)
            result = repr(row) if row and row.customer_id == customer_id else "no such order"
        else:
            result = await ctx.tool(track_shipment, m.tool_arg)
        history = [*history, ChatMessage("tool", result)]
    return FALLBACK

@chat.run
async def converse(ctx: Ctx, c: Conversation) -> None:
    async for turn in ctx.each("turns", ctx.events("message"), init=[]):
        history = [*turn.state, ChatMessage("user", turn.item["text"])]
        reply = await agent(ctx, c.customer_id, history)
        ctx.act(send_mail, Email(ref=ctx.key, purpose=f"reply:{turn.index}", customer_id=c.customer_id,
                                 subject="Re: your question", body=reply))
        turn.state = [*history, ChatMessage("assistant", reply)]
```

- **Difficulty 2.** One workflow, about 22 lines, no child workflow in user code. An order that changes after a turn does not re-derive that turn.
- **Mechanism.** `ctx.each` first ships as one child case per item (SDK-only), which is what S5 does by hand today. Work per message then grows with the length of the conversation. Constant cost needs seals and an events tail key (engine, medium).
- **Still worse than Restate (1).** Restate's handler returns the reply to the caller and each hop costs milliseconds. Here each model or tool hop is at least one engine cycle, and the caller must wait on a result. I would not pitch mz-agents for interactive chat until eager calls exist. It is better than Restate on one point: the reply is sent at most once.

### S6. Paginated accumulation

```python
wf = Workflow("statement", cases="billing.statements_due")     # a view: one row per (customer, month) once the month closed

@tool("invoices.page_totals", retry=Retry(5))
async def page_totals(customer_id: str, cursor: str | None) -> PageSummary:
    page = await invoices.list_page(customer_id, cursor)
    return PageSummary(totals=sum_by_currency(page.invoices), next_cursor=page.next_cursor)

@wf.run
async def build(ctx: Ctx, req: StatementRequest) -> dict[str, int]:
    pages = ctx.loop("pages", init=Running())
    async for it in pages:
        page = await ctx.tool(page_totals, req.customer_id, it.state.cursor)
        it.state = it.state.add(page)
        if page.next_cursor is None:
            it.stop()
    ctx.act(send_mail, statement_mail(req, pages.state.totals))
    return pages.state.totals
```

- **Difficulty 2.** The code is as short as DBOS's. The trigger is a SQL view instead of a cron job, which no competitor can do.
- **Mechanism.** Tool memoization exists today, and a crash on page 150 refetches nothing (verified in the notes, comparisons/mz_agents/NOTES.md S6). `ctx.loop` bounds what each run replays. Case relations exist today (src/mz_agents/sdk/declarations.py:539).
- **Still worse than DBOS and Restate (1).** Each page costs about 0.7 s of engine cycles (measured in comparisons/mz_agents/NOTES.md). 200 pages take minutes where the others take seconds. Answering tool calls inside the invoke loop (runtime change, designed in docs/ideas) is what closes this. Until then, 2.

### S7. Saga across three bookings

```python
def booking(name: str, book, cancel) -> Action:
    @action(f"travel.cancel_{name}", key="trip_id", idempotent=DAY, retry=Retry(5))
    async def undo(a: Cancel, idem: str) -> None:
        await cancel(a.ref, idem)

    @action(f"travel.book_{name}", key="trip_id", idempotent=DAY, retry=Retry(5), permanent=(PermanentFailure,),
            undo=undo, undo_args=lambda a, ref: Cancel(trip_id=a.trip_id, ref=ref))
    async def do(a: Booking, idem: str) -> str:
        return await book(a.trip_id, idem)
    return do

BOOK = {"flight": booking("flight", travel.book_flight, travel.cancel_flight),
        "hotel": booking("hotel", travel.book_hotel, travel.cancel_hotel),
        "car": booking("car", travel.book_car, travel.cancel_car)}

wf = Workflow("trip")

@wf.run
async def trip(ctx: Ctx, t: Trip) -> dict[str, str] | None:
    refs: dict[str, str] = {}
    try:
        for name, act in BOOK.items():
            refs[name] = await ctx.act(act, Booking(t.trip_id))
    except EffectFailed:
        await ctx.undo()                    # committed effects of this case, newest first, one at a time
        ctx.act(send_mail, failed_mail(t))
        return None
    ctx.act(send_mail, itinerary_mail(t, refs))
    return refs
```

- **Difficulty 1.** The textbook saga, the same size as the others. Cancelling the case runs the same undo.
- **Mechanism.** Action results (engine, small). `ctx.undo()` is SDK-only once results exist: the run still declares the bookings, then declares each undo in reverse order and waits for it. Undo on cancel is the automatic-undo engine change.
- **Against the best competitor (DBOS, 1).** Equal on code. Slower per booking by one gate round trip. Better on one point: the undo is declared once on the action, so every workflow that books a flight gets it.

### S8. The code changes while 1,000 cases wait

The rule in `choose` changes from a flat limit to a limit by customer tier.

```python
# v2 of choose(): one line changes
    limit = ctx.get(policy).auto_limit_cents * (2 if ctx.get(customers, t.customer_id).tier == "gold" else 1)
    if remedy.kind == "refund" and remedy.amount_cents > limit:
```

```
$ mz-agents serve app:ENDPOINT --code-version v2 --port 8766 &
$ mz-agents rollout plan refund --to v2
  refund: 1,000 open cases, all waiting in step `choose` on approval "refund"
     612  unchanged       same request, answer and deadline kept
     388  approval withdrawn, then payments.refund declared (settle 30s)
       0  model calls re-asked
       0  committed effects undone
       0  conflicts
  4,210 finished `choose` steps are fixed and are not re-run
$ mz-agents rollout apply refund --to v2 --canary 5
$ mz-agents rollout apply refund --to v2
```

- **Difficulty 1 with the plan, 2 today.** Today the author bumps `code_version` and calls `Client.rollout` (verified, src/mz_agents/client.py:177-186). Waiting cases re-run on v2 and the 388 drop their request. There is no version branch and no replay test. What is missing today is any way to see the effect first. A reworded prompt would re-ask the model for 1,000 cases, and a changed decision on a case with a committed refund would reverse it. Nothing reports either before it happens.
- **Mechanism.** Rollout and version assignment exist. The plan is a shadow invocation of v2 against each waiting run's recorded snapshot, compared with its recorded intents (runtime-only). Settled steps keep finished work out of the blast radius.
- **Against the competitors.** Temporal: wrap the change in `workflow.patched` and replay-test. Waiting workflows are past the branch, so they keep the old rule unless the author also signals or resets them [T8]. Restate: in-flight invocations finish on the deployment they started on [R7], so the waiting cases keep the old rule. DBOS: recovery runs only the matching application version, so the author patches or forks [D5][D6]. I score them 4, 4 and 3. Those three scores are my estimates from the cited docs, not from code that ran.

### Score table

| Scenario | Temporal | Restate | DBOS | mz-agents today (COMPARISON.md) | mz-agents today (my score) | Proposed | What moves it |
|---|---|---|---|---|---|---|---|
| S1 refund with approval | 2 | 2 | 1 | 2 | 2 | **1** | settled step, result |
| S2 chargeback | 4 | 4 | 4 | 2 | 3 | **2** | settled step, automatic undo, deadlines |
| S3 data wait | 3 | 3 | 3 | 2 | 2 | **1** | result, `ctx.until` |
| S4 shared work, dedup | 4 | 2 | 2 | 2 | 2 | **1** | child timeout, `retain=` |
| S5 agent loop | 2 | 1 | 2 | 3 | 3 | **2** | `ctx.each`. 1 needs seals and eager calls |
| S6 200 pages | 2 | 1 | 1 | 3 | 3 | **2** | `ctx.loop`. 1 needs eager calls |
| S7 saga | 2 | 2 | 1 | 3 | 3 | **1** | result, declared undo, `ctx.undo` |
| S8 code change, 1,000 waiting | 4 | 4 | 3 | not scored | 2 | **1** | rollout plan |
| Sum | 23 | 19 | 17 | | 20 | **11** | |

I score S2 today at 3, not 2. The shipped S2 has three known wrong behaviors under plausible inputs: a lowered policy limit can reverse a paid refund, a flapping flag restarts the approval clock, and a flag that clears after a reversal reports `refunded`. A scenario that needs that much knowledge of the model to get right is not a 2.

## 5. The adoption case against it, and the answer

The strongest case a Temporal or Restate user would make, in their words.

**1. "Your failure mode is silent and mine is loud."** Break determinism in Temporal and a replay test or a non-determinism error says so [T1][T10]. Write an mz-agents step that reads a field its own effect changes, and the system reverses a customer's refund with no error anywhere. The rule is in a docstring (src/mz_agents/sdk/ctx.py:695-701) and nothing checks it.
*Answer: conceded for today. This is the most serious objection.* The proposed API answers it in three ways. Settled steps make "fixed" the default for work that has been done. `check_stable` re-runs a workflow after its own effects and fails the test if the declarations differ, which is the analogue of a replay test and can run on every example by default. The SDK can raise when a run reads, outside a settled step, a field that an action it declares names in `Writes`. None of the three is built.

**2. "I have to run a streaming database to send an email."** Materialize, CDC for every table, a runtime and an endpoint, against one binary [R10] or a library on the Postgres I already have [D1].
*Answer: conceded.* `mz-agents dev` makes the laptop experience one command. Production stays heavier than DBOS and Restate. The product only makes sense where decisions depend on data in Materialize, or where Materialize is already there.

**3. "Seconds per step."** Settle windows, reserve and recheck, one subscription cycle per awaited key. S6 measured about 0.7 s per page (comparisons/mz_agents/NOTES.md).
*Answer: conceded for request paths and chat.* Eager calls in the invoke loop and `settle=0` for effects declared after a settled decision cut it. They do not make it a request-path system. Publish p50 and p99 from row change to action start. No measurement exists today.

**4. "One runtime, protocol version 0, Python only, no UI, no history."** The paper states one runtime per schema as an assumption (section 6.1). Superseded runs are deleted (section 5.8), so there is no audit trail of what a case did.
*Answer: partly conceded.* The runtime holds no state, so active and passive failover is a small step, and the unused `leases` table suggests it was planned (src/mz_agents/runtime/sql/tables.sql:131). The protocol has conformance vectors (docs/conformance/vectors.json), so a second SDK is feasible. History needs an append-only audit export before maintenance deletes rows. Maturity is not a design question and takes years.

**5. "Who staffs the operator queue?"** Conflicts and unknown outcomes stop and wait for a person. Temporal retries.
*Answer: the contract is right and the default is right, but it must be configurable.* `on_conflict="first"` and a clear rule that an idempotent action never produces `unknown` inside its window remove most of the queue. Ship a view and a CLI command that list what waits on a person and why.

**6. "Reactivity only covers data you have ingested."** An API-only balance is a tool with `fresh_for`, which is polling again.
*Answer: true.* Say so in the README.

**7. "Memory per waiting case."** A 120 day watch keeps its read keys indexed for 120 days.
*Answer: unmeasured.* Settled steps reduce live keys to the ones the body reads. Publish bytes per live case.

**What it would take to win that user.**

- **Getting started.** `pip install mz-agents`, `mz-agents dev app:ENDPOINT`, a case running in five minutes with no SQL typed. Today the path is a docker command, a setup script, two processes and manual inserts (examples/README.md).
- **Local development.** One process, reload on save, and `mz-agents why <case>` that prints what the case waits on and what holds each effect. The views already hold the answer.
- **Testing.** `run_step` in memory for decision logic, `check_stable` for the fixed-point rule, `Simulation` for end-to-end. A per-test time scale so that a seven day wait takes a second. The floor of the scale on Materialize's timestamp granularity must be measured first.
- **Tooling.** `ps`, `why`, `trace`, `approvals`, `effects`, `rollout plan`. A small web UI over the same views. OpenTelemetry spans per run and per effect.
- **A migration table.** Activity to action or tool, signal to event, query to SQL, update to `ask`, timer to sleep, continue-as-new to `each` and `loop`, patch to rollout.
- **Numbers.** Latency, memory per case, cases per runtime.
- **S8 in the comparison**, run in all four frameworks.

## 6. Ranked changes

| # | Change | Leverage | Cost | Engine or SDK | Depends on |
|---|---|---|---|---|---|
| 1 | Record action results. `await ctx.act` returns them | Fixes S3 and S7, removes a fragile workaround, fixes a false docstring | Small | Engine: one column, one key | none |
| 2 | One body plus called settled steps. Return ends the case. Remove the `after=` chain and `ctx.finish` | Fixes the central gap for S1, S2, S5. Halves the concept count | Medium | SDK-only over child cases. Engine seals later for speed | A decision on ownership (section 8, item 2). Validated finish |
| 3 | Declared undo: `undo=`, `ctx.undo()`, automatic undo of orphans and on cancel, `undone` state | S7 becomes textbook, S2 loses its handler, fixes the flip-back misreport | Medium | `ctx.undo()` SDK-only. Automatic undo is engine | 1 |
| 4 | Test and dev loop: `run_step`, `check_stable`, per-test time scale, `mz-agents dev`, `why` | Answers the strongest adoption objection. Nothing else matters if the first hour is bad | Medium | SDK and runtime only | none |
| 5 | Waits: timeout on every wait, `ctx.until`, `ctx.first`, child failure raises, deadlines kept across all runs | Closes S4's hang, the approval clock bug, and the gap to Restate's `select` | Small | Mostly SDK. Deadlines table and failure key are engine, small | none |
| 6 | Rollout plan | Turns the versioning story from a claim into a tool. Unique to this model | Small to medium | Runtime-only | better with 2 |
| 7 | Surface cleanup: typed views, `ctx.get`, `permanent=`, drop `on_effect_failed`, demote `Writes` and `revisit` | Fewer lines and concepts in every scenario | Small | SDK-only | 1, 3 |
| 8 | Client: start returns a handle, `result(timeout)`, `describe`, idempotent start | Table stakes | Small | SDK-only | none |
| 9 | `ctx.each` and `ctx.loop` at constant cost: seals, events tail key | S5 and S6 stop growing with length | Medium | Engine | 2 |
| 10 | Eager tool and model calls inside the invoke loop | Cuts a cycle per call. Takes S6 to 1 | Medium | Runtime | none |
| 11 | Identity lifetimes: `retain=` on actions and children | A repeat refund next year works. S4's review expires | Medium | Engine | none |
| 12 | Audit export, OpenTelemetry, runtime failover, a second SDK | Adoption in regulated and larger shops | Large | Mixed | API settled |
| 13 | `ask` and entities | Restate's shape for chat and per-key state | Large | Engine and SDK | 2, 9 |

## 7. Agreement and disagreement with the pass 2 material

**Confirmed.**

- Action results are discarded and the docstring is wrong (COMPARISON.md finding 1). Verified: src/mz_agents/runtime/sql/tables.sql:66-76 and src/mz_agents/sdk/declarations.py:318. I found the same in pass 1.
- "Every read is a premise until finish" is the root cause of the S2, S5 and S6 pains (README section 1). Same diagnosis as my pass 1.
- Deadlines carry only from the previous run (COMPARISON.md finding 4). Verified: src/mz_agents/runtime/invoker.py:120-131.
- A function is the right grain for settled work, because Python cannot skip a block (programming-model.md). I reached the same shape independently.
- Live by default outside settled work (README section 4). I entered pass 2 proposing that admission pins a step's reads. The S2 rewrite in programming-model.md shows why that is wrong: the chargeback read must stay live after the refund so that the refund can be withdrawn or undone. I withdraw that proposal.
- Simplification C3, delete `on_effect_failed`, and B6, approvals are calls. Both shrink the surface with no loss. B6 also makes a general external completion almost free.
- The rows conceded in synthesis.md section 7: footprint, latency, scale, maturity.

**Disagreed.**

- **S2 scored 2 today.** I score it 3, for the three known wrong behaviors listed under the score table.
- **"S8 is already won, score 1."** The mechanism exists, with one test (tests/e2e/test_rollout_e2e.py:30). The NOTES themselves say a reworded prompt re-asks the model for all 1,000 cases. A rollout that can silently reverse committed work, with no preview, is a 2.
- **Phases as a sixth concept beside steps.** README decision 1 keeps `@wf.step(after=)` and adds `ctx.phase`, `ctx.loop`, `ctx.each`, and possibly `@wf.procedure`, `ctx.pin`, `ctx.where`, `wf.scan`, `Entity`. That is a larger surface than today's. The same capability should replace the step chain, not sit beside it.
- **The seals mechanism first.** The README's engine list for phases is a column, a table, three views, a new loop and protocol fields. Child cases already give "live while running, fixed once finished", and S5 proves it. Ship the API on that and build seals as an optimization behind the same API.
- **"A seal outlives the path that reached it."** The README lists this as a risk and accepts it. I think it is the wrong rule. See section 8, item 2.
- **Scans as a core construct.** A declarative fold language serves one scenario. Eager calls plus a settled loop get most of the gain.
- **`ctx.where` predicate reads.** The user has a streaming SQL engine. A comparison is a view column. This is a documentation pattern, not an API.
- **Own-writes option C.** With "decide in a step, act in the body" the freeze is not needed for correctness. I would not build it.

**Missed by all of it.**

- **Testing.** No proposal mentions tests. Time compression makes long waits slow (src/mz_agents/testing.py:322), and the purity of a step is not exploited.
- **A stability check.** The fixed-point rule can be tested mechanically. Nobody proposed it.
- **A rollout preview.** Pure steps make a dry run of new code against waiting cases possible. No replay system can do that.
- **No durable history.** Maintenance deletes superseded runs. An operator cannot reconstruct what a case did.
- **Cases from a view as the scheduler.** S6 needs something to start a statement per customer per month. In mz-agents that is a SQL view used as the case relation. The implementations start cases from code instead.
- **The client.** `start` returns nothing and `result` must be polled (src/mz_agents/client.py:113, 141).
- **Failed cases.** A failed run waits for an input to change. There is no retry policy for a step and no dead-letter view that an on-call person would watch.

## 8. Decisions only the author can make

1. **One body with called steps, or the step chain plus phases.** Recommendation: one body with called steps. It is the smaller surface and the shape competitors' users know.
2. **What happens to settled work the body no longer reaches.** The README says it stays owned until the case is cancelled. Recommendation: it is unwanted, like everything else the latest run does not declare. Its result is kept while the case lives, so reaching it again resumes it. Its committed effects are undone. This keeps one rule and makes S2 work with the refund inside or outside a step.
3. **Ship settled steps on child cases now, or wait for seals.** Recommendation: now. The API does not change when the mechanism does.
4. **Own-writes option C.** Recommendation: do not build it. Demote `Writes` to an optional prediction for other cases and add the SDK check for a live read of a declared write.
5. **Automatic undo or revisit handlers.** Recommendation: automatic undo for actions that declare one, an operator view for orphans that do not, and `revisit` kept but undocumented in the getting-started path.
6. **Conflict and unknown defaults.** Recommendation: keep "hold for an operator" as the default and add a per-action policy. Decide whether a product that needs a staffed queue is acceptable for the first users.
7. **Positioning.** Recommendation: "decisions that track other teams' data, and effects that must not repeat". Do not claim general-purpose durable execution, and name the conceded rows in the README.
8. **Is the engine's state a history.** Recommendation: add an append-only audit export. Without it, regulated users cannot adopt.
9. **Test time.** Recommendation: accept compression, add a per-test scale, measure its floor, and make the in-memory harness the default for decision logic.
10. **When to write a second SDK.** Recommendation: after the API in section 3 is settled, not before.

---

## Appendix. Pass 1 first assessment

Written before reading COMPARISON.md, REVIEW.md, the NOTES files, docs/ideas or the simplification plan. Kept as written, including the proposal I later withdrew.

### Strengths

- Reads as live premises. S2 and S3 need no poller, no CDC consumer and no signal plumbing. The three competitors all hand-roll a poller.
- The gate. Effects keyed by business key give cross-case dedup (S4), conflict detection, settle windows, budgets, pauses, `hold_while`, `confirm_when`. No competitor has an equivalent.
- Honest idempotency classes. A `NotIdempotent` action goes to `unknown` instead of being sent twice. The competitors all carry a "may send twice" comment.
- Approvals, model calls and shared children are first-class. Competitors build inboxes and attach-to-existing logic by hand.
- No history to version. A code change re-executes against the same snapshot.
- Simulation runs the real engine and has fault injection.

### Gaps

1. Action results are discarded. The outbox has no result column (src/mz_agents/runtime/sql/tables.sql:66-76). S3 and S7 recover a tracking number or booking reference by replaying the booking through a tool with the same idempotency key. That is fragile and only works inside the target's dedup window.
2. Nothing ever stays decided. Every read is a premise until the case finishes. S1 projects away `refunded_cents` to avoid self-reversal. S2 notes that a lowered policy limit re-asks approval for a refund already made. S5 moves each turn into a child case only to stop old turns re-deriving. The paper's own-writes freeze (section 3.8, `own_reads`, `frozen`) is not in the code: there is no such table or view, only `own_admitted` (src/mz_agents/runtime/sql/views/03_current.sql:166), and the `ctx.act` docstring tells authors to avoid reading fields the effect changes (src/mz_agents/sdk/ctx.py:695-701).
3. Compensation does not fit sagas. `revisit` fires when a step stops declaring an effect, and it gets effects unordered. S7 writes compensation as a second step.
4. Steps are a static `after=` chain with one root. No loops over steps, no calling a step with arguments. S5 and S4 use child workflows as the real unit of composition.
5. Waits are narrow. Timeouts exist only on approval and confirmed. A child has no timeout and a failed child blocks its parent forever. There is no general race.
6. No durable local state and no way to bound re-derivation. S6 re-folds every page on each run, and a long conversation re-derives every turn per message.
7. The client is thin. `start` returns nothing, `result` must be polled, no request and response to a running case, no describe, no list, no schedule.
8. Testing needs a Materialize container, and time is compressed rather than faked. At the default 1/600 scale a seven day wait takes about 17 minutes and a 120 day window takes almost 5 hours. There is no in-memory single step harness, although a step is a pure function of its snapshot.
9. Footprint. Materialize, a runtime, an endpoint, and CDC for every table read. One runtime, no horizontal scale, seconds of latency, Python only.
10. Concept count is high: workflow, case, step, run, round, view, premise, Pending, model, tool, action, effect, business key, settle, Writes, idempotency class, approval and material, child, events, named timers, finish, revisit, on_effect_failed, hold_while, confirm_when, salt, fresh_for, supersedes and issue, conflict, rollout. About 28.
11. The docstring of `action` says "Its return value is recorded" (src/mz_agents/sdk/declarations.py:318). It is not.

### The API I would sketch

- Steps become callable functions: `await decide(ctx, ticket)`. A called step is its own transaction. It is live while it runs and settled when it returns. The mechanism already exists: a child case whose finish ends validation.
- Returning ends a step. `ctx.finish()` goes away.
- One commit rule for the author: reads are live until the step acts on them. Once an effect of the step is admitted, the step keeps seeing what it decided on. This generalizes the designed own-writes freeze to the whole read set and removes the need to declare `Writes` for correctness.
- `await ctx.do(action, args)` declares, waits and returns the action's result.
- Declared undo: `@action(undo=...)`, with `ctx.undo()` for sagas, in reverse commit order, and automatic on cancel.
- Reaction after commit is explicit code: a later step that reads the flag and acts.
- `ctx.wait_for(view, key, predicate, timeout=)`, `ctx.race(...)`, timeouts on every wait, child failure propagates.
- A pure, in-memory step harness for tests, next to Simulation.
- A rollout plan: run the new code version against the recorded snapshots of waiting cases without recording, and report which approvals, effects and model calls would change.
- `mz-agents dev` single process mode, `why`, `trace`, `ps`.
- Entities for chat: one handler invocation per event with state carried, so cost per message is constant.

