# Giving a model tools

This page shows how to offer views, tools and actions to a model with `mz_agents.agent`, and how to run the model over them. It is for anyone whose workflow lets a model choose what to read and what to do.

A model that chooses needs a tool list, and each tool call it makes has to become a `ctx.read`, a `ctx.tool`, a `ctx.maintain` or a `ctx.commit`. An **entry** is one item of that list. You build the entries in the body, from the declarations you already have, and `run_agent` runs the model over them.

On this page, "`@tool`" means a tool in this guide's sense, an external read declared with `@tool`. A model's tool list is wider: it holds entries of every kind.

```python
from mz_agents.agent import Commit, Maintain, Read, model_tool, run_agent
from mz_agents.agent.anthropic import anthropic

clerk = model_tool("llm.clerk", anthropic("claude-opus-5-5"), version="1")


@wf.run
async def review(ctx: Ctx, inv: Invoice) -> Verdict:
    contact = await ctx.tool(vendor_directory, inv.vendor_id)
    result = await run_agent(
        ctx, clerk, f"Review invoice={ctx.key} billed_qty={inv.qty}",
        instructions=SYSTEM,
        output=Verdict,
        tools=[
            Read(purchase_orders, key=inv.po_id, description="This invoice's purchase order."),
            Read(receipts, key=inv.po_id, missing={"received_qty": 0},
                 description="The goods received so far against it."),
            Maintain(hold, bind={"invoice_id": ctx.key}),
            Commit(email, bind={"invoice_id": ctx.key, "vendor_id": inv.vendor_id, "to": contact},
                   approval="ap"),
        ],
    )
    return result.output


ENDPOINT = Endpoint([wf], tools=[clerk, vendor_directory], actions=[hold, release, revise, email], ...)
```

`run_agent(tools=...)` registers nothing. The views, `@tool`s and actions its entries use are registered on the endpoint as always.

## The entries

| Entry | The model supplies | A call does | The model is told |
|---|---|---|---|
| `Read(view, ...)` | the row's key | `ctx.read`, at once | the row, or `missing` |
| a `@tool`, or `Call(tool, ...)` | the `@tool`'s arguments | `await ctx.tool`, at once | the recorded answer |
| `Maintain(action, ...)` | the fields you did not bind | records the request | that it is queued |
| `Commit(action, ...)` | the fields you did not bind | records the request | that it is queued |
| `async def f(ctx, *, ...)` | its keyword arguments | runs it, at once | what it returns |

A bare `@tool` is an entry. A bare view or action raises `UsageError`: which rows a model may read, and whether an effect is taken back, are choices you write down.

Every entry needs a description. Pass `description=` to the entry, or to the declaration: `view(...)`, `@tool(...)` and `@action(...)` take one. A body's docstring is not used: it is written for the next engineer, not for a model. A function entry is the exception, and its docstring is its description.

An entry is named after the function its `@tool` or `@action` decorates, and a `Read` after the last part of its relation: `hold`, `track_parcel`, `orders`. Pass `name=` for another.

## Bind what the case decides

`bind=` fixes fields of an action's args, or parameters of a `@tool`. A bound field is not in the schema the model sees, and one the model sends anyway is refused.

```python
Maintain(hold, bind={"invoice_id": ctx.key})
# The model sees:  hold(reason)
# Declared:        ctx.maintain(hold, Hold(invoice_id=ctx.key, reason=<the model's>))
```

- **Every field of the action's `key=` must be bound.** The business key says which object the effect acts on, and the case fixes that.
- An action whose key the model completes says so: `model_chooses_key=("subject",)`. The model then decides how many effects there are, so the action must declare a `budget=`.
- Bind recipients. In the example above the body reads the vendor's contact and binds it as `to`, so the model writes the email's text and cannot choose who receives it.
- `Call(get_customer, bind={"customer_id": order.customer_id})` binds a `@tool`'s parameter the same way. For a tool from `McpServer.read_tools()` it binds a top-level argument of the server's arguments object.

## Reads

```python
Read(orders, where={"customer_id": convo.customer_id}, fields=("status", "tracking_no"),
     description="One of this customer's orders.")
Read(shipments, key=ctx.key, description="This order's shipment.")
```

- `key=` binds the key. The model calls the entry with no arguments.
- `where=` names field values a row must have. A row that does not match reads as absent: the model is told the same thing for another customer's order as for one that does not exist.
- `fields=` lists what the model is told. Only those and the `where` fields are read, so only they re-run the body. A column that changes often and that the model sees asks the model again each time.
- `missing=` is what the model is told for an absent row. The default is `"no such row"`.
- `result=` shapes what the model is told: `result=lambda row: f"ordered={row.qty}"`.

`Read(orders, description=...)` with neither `key=` nor `where=` lets the model read every row. That suits shared reference data and nothing else.

## Effects are declared when the model is done

A `Maintain` or `Commit` call is recorded. `run_agent` declares the recorded requests after the model's final answer.

- **Nothing is sent while the model is deciding.** A run that waits for a model turn or for an approval has declared nothing, so what earlier runs declared is held as it is. See [Decide before you maintain](../concepts/reacting-to-change.md#decide-before-you-maintain).
- **The last request for a business key wins.** A model that opens a ticket as normal and raises it to urgent three turns later asked for one ticket. The helpdesk sees one.
- **A loop that does not finish declares nothing.** See [When the model does not finish](#when-the-model-does-not-finish).
- **The model is not told an outcome.** It is told the effect is queued. A body that needs the outcome awaits the handle in `result.effects`, or declares the effect itself after `run_agent`.

What keeps a maintained effect standing is the replay. The body runs from the top on every run, the recorded model turns ask for the same effects, and `run_agent` declares them again. When something the model read changes and the model, asked again, no longer asks for the hold, that run does not declare it and the engine undoes it.

### A model that words things differently

An effect's identity is its action and all of its args. A model asked again after a small change may word a free-text field differently, and that is another version of the same effect.

- For `Maintain`, give the action an `update=`. The engine then edits the effect in place. Without one it undoes the old version and sends the new, and for a payment hold that is a gap. `Maintain` raises `UsageError` when the model supplies a field and the action has no `update=`, unless you pass `replace=True`.
- For `Commit`, nothing is sent for other args once the effect has happened: a committed effect is once per case and business key. The engine records a notice. Nobody is asked to approve the reworded effect.
- Prefer fields a model cannot reword: an enum, an amount, an ID.

## Approvals

```python
Commit(email, bind={...}, approval="ap")
Commit(pay, bind={...}, approval=Approval("ap", timeout=timedelta(hours=4), when=lambda a: a.amount_cents > LIMIT))
```

The request is asked with `ctx.approval` when the model calls the entry. It shows the full args and which of them the model chose.

- **Approved:** the request is recorded.
- **Edited:** the reviewer may change the fields the model chose. An edit that changes a bound field is refused, and the call is treated as not approved.
- **Anything else:** nothing is recorded. The model is told the call was not made, with the reviewer's note, and may try again.

A request is named `<entry>:<business key>:<n>`. `n` counts the model's calls to that entry in the run, so a revised call after a rejection is a new request, and every replay names them the same.

An approval answers for the args, not for the reasons. The same args reached on a later run, for other reasons, read the answer already given.

## A function as an entry

```python
async def quote(ctx: Ctx, *, warehouse: str) -> str:
    """Quote shipping from one of our warehouses to this order's address."""
    if warehouse not in WAREHOUSES:
        raise Refused(f"{warehouse} is not one of our warehouses")
    order = ctx.get(orders, order_id, fields=("ship_zip",))
    return f"service={(await ctx.tool(quote_shipping, warehouse, order.ship_zip))['service']}"
```

A function over `ctx` is the escape hatch: two reads merged into one answer, a result shaped by code, a rule checked before a call. Its arguments are the parameters after `ctx`. Raise `Refused` to tell the model why a call was not made.

It gets the real `ctx`. An effect it declares is declared at once, not when the loop ends, so deciding before maintaining is yours to keep. For a rule on an effect entry, `check=` is simpler: `Maintain(pay, ..., check=lambda a: "Refused: not the invoiced amount." if a.amount != owed else None)`.

## What the model can get wrong

`Toolbox.call` answers everything a model can cause with an error result the model reads and can correct: an unknown tool name, arguments that do not validate, a bound field it tried to set, a key that is not one, a `@tool` call that failed, a call a reviewer did not approve. None of them fails the run.

A failed `@tool` call tells the model only that the call failed. The tool's own error text is logged with `ctx.log`. Pass `Call(tool, show_errors=True)` when the text is meant for the model, such as a query's syntax error.

## The model

```python
clerk = model_tool("llm.clerk", anthropic("claude-opus-5-5"), version="1")
```

`model_tool(name, ask, *, version)` is a `@tool` that asks a model for one turn. Register it with `Endpoint(tools=[...])`.

- The whole request is what an answer is recorded by: the instructions, the transcript, the tool specs and the output schema. Change one and the model is asked again, with no version bump.
- `version` covers what the request does not hold. `anthropic(model, **settings)`, in the `anthropic` extra, digests the model ID and its settings into the version for you.
- `ask` is any `(request) -> answer`, sync or async. For a test, pass a plain function. `mz_agents.agent.testing.scripted` builds one from a script.
- A refusal, or an answer cut off at `max_tokens`, is an error answer, and `run_agent` raises `ToolError`.

**Editing a description, the instructions, an entry list or the output model asks every turn of every live case again when you deploy.** They are all part of the request. Treat a prompt change as a rollout.

## `run_agent`

```python
result = await run_agent(ctx, model, input, tools=[...], instructions=None, output=None,
                         max_turns=8, on_limit=FAIL)
```

| Field | Is |
|---|---|
| `result.output` | the validated `output=` instance, or the model's final text |
| `result.messages` | the transcript. Pass it back as `input`, with a new message, to continue |
| `result.effects` | the handles of the effects declared |
| `result.usage` | token counts summed over the turns |
| `result.completed` | False when the loop reached `max_turns` |

`input` should hold only what the decision depends on. It is the first thing every turn's request contains.

Where it may be called:

- **A workflow body:** any entry.
- **A step:** every entry but `Maintain`, which raises `UsageError`. A step decides once. Give the step `output=Plan` and maintain from the plan in the body.
- **An iteration of `ctx.each`:** every entry but `Maintain`, for the same reason. One call per user message, with the earlier messages as input, is a conversation.

### When the model does not finish

A model can loop. At `max_turns`, `on_limit` decides:

- **`on_limit=FAIL`**, the default, raises `AgentTurnLimitError`. Left uncaught, the run fails. A failed run freezes the case's effects: nothing new is sent and nothing is undone, until something the run read changes. It shows as failed in `mz-agents why`.
- **`on_limit=value`** returns `value` as the output, with `completed` False. The run declares nothing, so every effect an earlier run maintained is withdrawn and undone.

Choose by what "no decision" should mean. For a payment hold, freezing is the safe reading. For a chat reply or a plan made in a step, a fallback value is.

## Take a decision away from the model

Approvals and budgets act when an effect is declared. Nothing asks anyone when a model stops asking for a maintained effect: the engine undoes it. A model talked out of `hold` by text it read releases the hold.

Where taking an effect back should not be up to a model, give it no `Maintain` entry. Run it in a step with `output=Plan`, and declare the effects from the plan in the body, by rule:

```python
@wf.run
async def rescue(ctx: Ctx, late: LateOrder) -> Plan:
    shipment = ctx.get(shipments, ctx.key, fields=("status",))
    plan = await ctx.step(investigate, ctx.key, shipment.status)   # run_agent(..., output=Plan) inside
    if plan.kind == "reship":
        ctx.maintain(reserve, Reservation(order_id=ctx.key, warehouse=plan.warehouse))
    return plan
```

What a model reads is untrusted text. A row, a `@tool` answer or an MCP result can carry instructions, and a model may follow them. The entries are the limit on what it can then do: bindings fix who and what an effect acts on, `where=` what it can read, a budget how often, an approval whether. None of them reads the text a model writes.

## A hand-written loop

`run_agent` is a small loop over a `Toolbox`. A body that needs its own loop uses the toolbox directly:

```python
kit = Toolbox([Call(get_customer, bind={"customer_id": order.customer_id}), Maintain(create_ticket, bind={...})])
for _ in range(MAX_TURNS):
    content = (await ctx.tool(LLM, {"instructions": SYSTEM, "messages": messages, "tools": kit.specs(), "output": None}))["content"]
    calls = [b for b in content if b["type"] == "tool_use"]
    if not calls:
        kit.declare(ctx)
        return text_of(content)
    results = await kit.call_all(ctx, [(c["name"], c["input"]) for c in calls])
    ...
```

- `specs()` is the tool list to show the model.
- `call_all(ctx, calls)` runs one turn's calls. The reads, `@tool` calls and approvals of a turn are asked for together, in one pass through the engine.
- `declare(ctx)` declares what the model asked for. Call it once the model is done, and not at all when it did not finish.

Build a `Toolbox` in the body, once per run. It holds that run's requests.

## Examples

- [`agent_invoices`](../../../examples/agent_invoices/app.py): the example on this page, with a rejected email and a reworded hold.
- [`agent_helpdesk`](../../../examples/agent_helpdesk/app.py): MCP reads as entries, a hand-written loop, and a customer profile that tries to steer the model.
- [`agent_late_orders`](../../../examples/agent_late_orders/app.py): the model in a step, returning a plan the body acts on, and an investigation that never finishes.
- [`agent_assistant`](../../../examples/agent_assistant/app.py): a conversation, one `run_agent` call per message.

## Related

- [Tools](tools.md), for `@tool`, memoization and writing a model call by hand
- [Choosing maintain or commit](maintain-or-commit.md)
- [Asking people](approvals.md)
- [Steps](steps.md) and [Loops](loops.md)
- `mz_agents.integrations.langchain` and `mz_agents.integrations.openai_agents`, to run those frameworks' agents in a body
