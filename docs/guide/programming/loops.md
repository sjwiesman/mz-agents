# Loops

This page shows how to iterate with `ctx.each` and `ctx.loop`, and when to use each instead of a plain Python loop. It is for anyone building a conversation, a paginated fetch, or any process that repeats.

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

## Which to use

| You have | Use |
|---|---|
| A sequence of items that grows by appending, such as events | `ctx.each` over `ctx.events(name)` |
| A fixed list known up front, such as the line items of an order | `ctx.each` over the list |
| A process that decides as it goes when to stop, such as a cursor or a retry ladder | `ctx.loop` with `it.stop()` |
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
- [Reference: `ctx.each`](../reference/ctx.md#ctxeach), [`ctx.loop`](../reference/ctx.md#ctxloop), [`Iteration`](../reference/ctx.md#iteration)
