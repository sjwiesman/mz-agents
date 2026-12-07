# mz-workflows documentation

This is the user guide for mz-workflows. mz-workflows runs materialized workflows, and `mz_workflows.agents` builds materialized agents on them: workflows whose decision a model makes. This page says what a materialized agent is, why you would build one, when it fits your problem and when it does not, and where to find everything else. It is for Python developers who build agents and workflows, and for the operators who run them.

## What a materialized agent is

Operational agents do work on the systems that run the business: they hold orders, issue refunds, book shipments and grant access. When the data behind a decision changes, the actions taken from it stay in the world. An order held for a recall must be released when the recall is lifted. A refund must be reversed when a chargeback opens. Keeping actions in line with changing data usually means writing machinery around each agent: something that detects which changes matter, wakes the agent, gives it fresh and consistent context, decides whether to ask the model again, works out which earlier actions no longer hold, and reverses them safely.

A materialized agent removes that machinery. You describe which actions should be in effect given the current data, and the engine keeps them so. A materialized view keeps a query's results current as its inputs change. A materialized agent keeps its actions aligned with its decision as its context changes.

The decision is ordinary async Python. It may call a model or ask a person, and it does not have to. In code, a materialized agent is a `Workflow`, and each instance of it is a **case**.

A materialized agent runs one case for each row of a view, for as long as the row is there. The body is a plain function of the data: the engine runs it again from the top whenever something it read changes, and whatever it returns is the case's current outcome. The body asks for actions in two ways. **maintain** means *this should be so for as long as I say it*: when a later run stops saying it, the engine undoes it, and when a run says it again, the engine does it again. **commit** means *do this one time*: once sent, it is a fact. To choose between them, ask: *if the reason for this goes away, should it be taken back?* A case ends in one of two ways. If the row leaves the view, what was maintained is undone. If the body says **end**, the case ends with what it committed; ending keeps nothing by itself, so the body commits what stays first. Either way, what was committed stays. If the row comes back later, after any `grace=` the workflow allows, that is a new case, starting fresh.

```python
@wf.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    if ctx.rows(payments)[ticket.order_id].open_chargeback:
        return ctx.end(Remedy(kind="reply_only", rationale="a chargeback is in progress"))
    remedy = await ctx.step(choose, ticket)               # a model and a person, fixed once chosen
    if remedy.kind == "refund":
        paid = Refund(order_id=ticket.order_id, amount_cents=remedy.amount_cents)
        await ctx.maintain(refund, paid)
    await ctx.sleep(timedelta(days=120), name="chargeback_window")
    if remedy.kind == "refund":
        ctx.commit(refund, paid)                          # the refund stays
    return ctx.end(remedy)
```

The cases come from a view that keeps every ticket for the 120 days a chargeback may arrive, open or closed, so closing a ticket does not end its case and undo its refund. If a chargeback opens while a person is deciding, the request leaves their queue. If it opens after the refund was paid, the ending run does not maintain the refund, so the refund's undo reverses it. After 120 days the case ends and the refund is permanent. Nothing in the code says "when the chargeback flag changes, do this". [Choosing maintain or commit](programming/maintain-or-commit.md) shows how to decide which of the two an action wants.

The agent keeps its own actions in line with its decision. It does not undo what other systems or people change, and it leaves committed actions alone.

## How it runs

Every *run* of the body executes it from the first line against one consistent snapshot of the data it reads. The engine records what each run read, and when any of it changes, it runs the function again. A change to data the run did not read does not wake it. Answers from models, observables and people are recorded, so a run that repeats asks nobody twice, and the model is asked again only when what it is asked changes. The engine also records the rest of the execution history it needs, such as fixed steps and loop iterations, so a crash or a restart resumes without repeating work. External writes, such as a refund or an email, are *effects*: the body declares them with `ctx.maintain` or `ctx.commit`, and the engine sends each one once, through a *gate*, under its business key.

The engine itself is a set of SQL views over insert-only tables, maintained by [Materialize](https://materialize.com). Materialize observes each source transaction atomically, gives every read in a run one logical timestamp, and pushes changes as they happen, so the engine knows which runs a change affects without polling. Every decision the engine makes, such as which cases are due, which effects may be admitted and which must be undone, is a query you can run. A small runtime process moves rows between the database and the workers that host your code, which connect to it.

A durable workflow engine such as Temporal records a process and replays it. A materialized agent recomputes what should be from current data. [Compared with durable workflows](concepts/compared.md) explains the difference, and how the two combine.

## Who it is for

- **Developers** who write agents and processes that read data other systems own, wait hours or days for people and data, call a model for a few decisions, and perform effects that must not repeat.
- **Operators** who run those processes and need to see, from SQL, why any case is waiting and what any effect is doing.

You need to know Python and `async`. You do not need to know Materialize, SQL view maintenance, or any internal vocabulary. The [concepts](#concepts) introduce every term.

## When it fits

mz-workflows is built for decisions that must track data other teams write, and for effects that must not repeat.

- **A decision that must be revised when its facts change.** A refund that must stop, or be reversed, when a chargeback opens. In other durable execution systems you write a change feed, a handler, a re-check before acting, the withdrawal of pending requests, and a compensation branch. Here the body reads the flag, and the engine does the rest.
- **A wait on a data condition.** Send a survey when a shipment is marked delivered. `rows.until` waits on the row, with no feed or poller to write.
- **Work whose membership changes.** Hold every order while it is on a recall list. A case per row starts when the row appears and ends, with its maintained effects undone, when the row leaves.
- **A long-lived entitlement that tracks a policy.** A perk maintained while a customer is gold, and revoked when they are not.
- **Effects that must not repeat.** A maintained effect is identified by its action and arguments, not by the case that declared it, so equal effects from two cases are sent once. A committed effect is sent once for its obligation: by default once for the row, across its stays. An action whose target cannot deduplicate is attempted at most once, and doubt goes to an operator.
- **Many cases that wait for a long time.** A waiting case is a few rows and a timer in the database, with no process, poller or timer service.

## When it does not fit

- **Fast agent loops and chat.** Every awaited answer costs at least one pass through the database and one run of the body. A conversational agent with many quick observable turns is better served by a system that keeps the conversation in memory.
- **Tight loops.** Each loop iteration costs a run and a fresh read. A loop over hundreds of pages of an API is slow compared with a framework that replays an in-memory history.
- **Uptime targets.** The runtime is one process per engine, with no failover. While it is down, nothing runs. Restarting it loses nothing, but it does not take over automatically.
- **A small footprint.** A deployment needs a Materialize cluster that runs all the time, replication from each source system (which the team that owns it must grant), a runtime process and your workers. It does not shrink to a library on Postgres or a single binary.
- **Acting on every transition.** Effects wait out a settle window, and the engine acts on the value that survives it. A design that must act on every flip of a flag, however brief, should not use it.
- **Decisions that must never be revised.** These work, but you must put the decision in a step, which fixes its result once it returns, and `commit` what it decides. A body that reads outside a step reacts to every change.

## Map of the documentation

### Start here

- [Getting started](getting-started.md): install, run a first workflow with `mz-workflows dev`, watch a case, and write a first test.
- [Tutorial](tutorial.md): build the refund workflow in seven stages, from a call to a model to a test of a chargeback that arrives mid-flight.

### Concepts

How the engine works, and the terms the rest of the guide uses. [Concepts overview](concepts/index.md).

- [Compared with durable workflows](concepts/compared.md): a decision versus a process, agent frameworks, and what a materialized agent does not do.
- [How it works](concepts/how-it-works.md): the model in one page, from a ticket arriving to a refund reversed.
- [Runs and reads](concepts/runs-and-reads.md): cases, runs, and why the body executes from the top every time.
- [Reacting to change](concepts/reacting-to-change.md): what happens when data a run read changes, at every point in a case's life.
- [Acceptance and seals](concepts/acceptance-and-seals.md): how a run, a step or an iteration is fixed, and how a case ends.
- [Ownership](concepts/ownership.md): what a case owns, and why only an accepted run withdraws what it omits.
- [Effects](concepts/effects.md): business keys, the gate, settle and idempotency windows, and the states of an effect.
- [Undo](concepts/undo.md): what is undone and when, `undo=`, `update=` and sagas.
- [Parents and children](concepts/parents-and-children.md): child cases, shared children, and what a parent's decision means for them.
- [Time](concepts/time.md): timers, deadlines, `commit_after=`, `grace=` and the database's clock.
- [Guarantees](concepts/guarantees.md): what the engine guarantees, under which assumptions, and what it does not.
- [Glossary](concepts/glossary.md): every term, defined once.

### Programming

Writing workflows: views, actions, observables, the context API, steps, loops, children, events, errors and testing. [Programming guide](programming/index.md). Start with [Choosing maintain or commit](programming/maintain-or-commit.md).

### Reference

Exact signatures, parameters, defaults and errors of the SDK, the `Client`, the test observables and the `mz-workflows` command line. [Reference](reference/index.md).

### Operations

Deploying the engine, running the runtime and workers, watching cases with `why`, deciding unknown effects, resolving conflicts, pausing actions, rolling out new code, retention and audit export. [Operations guide](operations/index.md).

### Patterns

Worked solutions to recurring problems: sagas, waits on data, shared work, fan-out over changing membership, agent loops, and others. [Patterns](patterns/index.md).

## Further reading

The design paper, [`docs/papers/mz-workflows.md`](../papers/mz-workflows.md), describes the execution model, the system design, the guarantees and the costs in full. [`comparisons/REACTIVITY.md`](../../comparisons/REACTIVITY.md) compares the same reactive scenarios written for mz-workflows and for other durable execution frameworks.
