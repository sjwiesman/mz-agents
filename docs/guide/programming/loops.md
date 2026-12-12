# Loops

This page shows how to iterate with `ctx.each`, `ctx.loop` and `ctx.fold`, and when to use each instead of a plain Python loop. It is for anyone building a conversation, a paginated fetch, or any process that repeats.

A plain `for` loop in a body works, but every run replays it from the top. For a few iterations of memoized calls that is fine. For a long or growing sequence it is not: each run reads every earlier iteration again. `ctx.each` and `ctx.loop` make each iteration a sealed scope, like a [step](steps.md). A later run starts after the newest sealed iteration, with the state it left, and reads one checkpoint however many iterations came before.

## `ctx.each`: one iteration per item

Use `ctx.each` when the iterations follow a sequence of items, especially events that arrive over time. A chat assistant runs one iteration per user message:

```python
class Conversation(BaseModel):
    turns: list[ChatMessage] = []


chat = Workflow("assistant")


@chat.run
async def converse(ctx: Ctx, inp: Customer) -> Conversation:
    turns = ctx.each("turns", ctx.events("message"), init=Conversation())
    async for it in turns:
        history = [*it.state.turns, ChatMessage(role="user", content=it.item["text"])]
        reply = await agent(ctx, inp.customer_id, history)
        ctx.commit(send_message, Message(conversation_id=ctx.case_id, index=it.index, text=reply))
        it.state = Conversation(turns=[*history, ChatMessage(role="assistant", content=reply)])
    if ctx.events("closed"):
        return ctx.end(turns.state)
    return turns.state
```

- `ctx.each(name, items, *, init)` returns a loop to iterate with `async for`.
- Each iteration is an `Iteration` with `item`, `index` and `state`. `state` starts as what the previous iteration left, `init` for the first. Set `it.state` to what the next iteration should see.
- After the loop, read the final state from the loop's `.state`.
- The loop ends when `items` runs out. An empty `items` never enters it.
- Each reply is committed: a message sent is a fact. The case lives until a `closed` event makes the body return `ctx.end`, or until it is stopped. `ctx.end` raises `UsageError` inside an iteration, so end after the loop.

Over `ctx.events(name)`, a run reads only the events after the newest sealed iteration. A new message runs only its own turn, and a reply already sent is never re-derived when an order row changes later.

An iteration is reused only while the body's input, `init` and every item up to it are unchanged. Otherwise awaiting the loop raises `StepInputChangedError`. So feed `ctx.each` append-only items, such as events. If an accepted run's items stop reaching an iteration, that iteration and every later one are dropped: their effects not yet sent are withdrawn, and their maintained effects are undone.

## `ctx.loop`: iterate until you stop

Use `ctx.loop` when the number of iterations is decided as you go, such as following a pagination cursor. `it.item` is `None`, and an iteration calls `it.stop()` to make itself the last.

```python
class Running(BaseModel):
    cursor: str | None = None
    total_cents: int = 0


statement = Workflow("statement")


@statement.run
async def build(ctx: Ctx, req: StatementRequest) -> int:
    pages = ctx.loop("pages", init=Running())
    async for it in pages:
        page = await ctx.observe(list_page, req.customer_id, it.state.cursor)
        it.state = Running(cursor=page.next_cursor, total_cents=it.state.total_cents + page.sum_cents)
        if page.next_cursor is None:
            it.stop()
    return pages.state.total_cents
```

Each sealed iteration is a checkpoint. A later run reads only the newest and starts after it, so a run costs the same at iteration 200 as at iteration 2. Once the iteration that stopped the loop is sealed, a run skips the loop entirely. The loop is reused only while the body's input and `init` are unchanged.

## `ctx.fold`: a state folded through a pure transition

`ctx.fold` runs a transition function again and again, each time with the state the one before returned, until one returns `Stop`. It is not sealed: the transitions run in the scope that awaits the fold, and read, observe and ask for approval as that scope does. A changed read re-runs the body, and the fold with it, like a plain loop.

```python
@dataclass(frozen=True)
class Review:
    cents: int = 0
    eligible: bool = False
    pay: bool = False

async def review(r: ReplayCtx, i: int, state: Review, invoice_id: str) -> Continue[Review] | Stop[Review]:
    if i == 0:
        return Continue(Review(cents=r.rows(invoices, fields=("cents",))[invoice_id].cents))
    if i == 1:
        return Continue(replace(state, eligible=r.rows(vendors, fields=("active",))["v7"].active))
    return Stop(replace(state, pay=state.eligible and state.cents < 5000))

@wf.run
async def decide(ctx: Ctx, invoice_id: str) -> None:
    decision = await ctx.fold("review", init=Review(), inputs=invoice_id, step=review)
    if decision.pay:
        ctx.commit(pay, Payment(invoice_id=invoice_id, cents=decision.cents))
```

A transition is a function of its arguments and what it reads through `r`:

- `step` is an async function defined at module level, or a static method. A lambda, a closure or a bound method raises `UsageError`. Pass what it needs in `inputs`, never by capture.
- `r` is a `ReplayCtx`: the case's identity, `rows`, `observe`, `approval`, `all`, a nested `fold`, and `log`. A transition declares nothing. Return what it decided as state, and declare where the fold is awaited. The body's `ctx` refuses everything else while a transition runs, the clock included.
- Each transition gets its own copy of the state and of `inputs`. A state that is a pydantic model or a dataclass is validated back into the type of `init`.
- Under `mz_workflows.testing_local` every transition runs twice, and a transition that returns something else the second time fails the run with `UsageError`. Set `MZ_WORKFLOWS_CHECK_FOLDS=1` on a worker to do the same there.

## Which to use

| You have | Use |
|---|---|
| A sequence of items that grows by appending, such as events | `ctx.each` over `ctx.events(name)` |
| A fixed list known up front, such as the line items of an order | `ctx.each` over the list |
| A process that decides as it goes when to stop, such as a cursor or a retry ladder | `ctx.loop` with `it.stop()` |
| A decision built from reads and observations in steps, such as an agent's turns | `ctx.fold` with a transition function |
| A short loop over memoized calls, a handful of iterations | a plain Python loop |

A plain loop re-reads every iteration on every run, and every iteration's reads stay live. Prefer `ctx.each` or `ctx.loop` once the count is unbounded or the iterations do work you want fixed.

Each iteration is at least one pass through the engine. Hundreds of short sequential iterations take far longer than in a framework that replays from a local log. A long tight loop is a poor fit, because every iteration waits for the engine to see its answer.

## Rules

- Iterations run one at a time. The body waits at the first iteration that waits.
- Leaving the loop with `break` or an exception ends no iteration.
- `items` and every state must be JSON-able. A state that is a pydantic model or a dataclass is validated back into the type of `init`.
- Each loop name may be reached once per run. A body that reaches one name twice raises `UsageError`.
- `ctx.each` and `ctx.loop` run only in a workflow body, not in a step, an iteration, a check or a handler. Calling them there raises `UsageError`.
- Calling `it.stop()` in a `ctx.each` iteration fails the run with `UsageError`. A `ctx.each` ends when its items run out.
- What code outside the loop reads re-runs the body but not a sealed iteration. An iteration that waits on something outside its loop still runs again when that changes.

## Related

- [Acceptance and seals](../concepts/acceptance-and-seals.md)
- [Reference: `ctx.each`](../reference/ctx.md#ctxeach), [`ctx.loop`](../reference/ctx.md#ctxloop), [`ctx.fold`](../reference/ctx.md#ctxfold), [`Iteration`](../reference/ctx.md#iteration)
