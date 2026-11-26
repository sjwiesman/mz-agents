# A toolbox: offering views, tools and actions to a model

Status: draft for review. Nothing here is implemented.

## Summary

A body that lets a model choose what to do has to build a tool menu, hand it to the model, and route each tool call back to `ctx.read`, `ctx.tool`, `ctx.maintain` or `ctx.commit`. Every example writes that bridge by hand. This proposes three things, each usable without the next:

1. **Exposures.** A view, a `@tool` and an `@action` can each be offered to a model directly. The schema, name and description come from the declaration. Arguments the case fixes are bound in the body and hidden from the model.
2. **`Toolbox`.** A list of exposures. It produces the menu and dispatches a tool call. It replaces the hand-written wrappers in all three integrations.
3. **`model()` and `ctx.agent`.** A standard model declaration and a small loop over a toolbox, so an agent needs no outside framework.

The invoice example's `tools_for` (35 lines) and its `create_agent` call become:

```python
clerk = model("llm.clerk", anthropic("claude-opus-5-5"), version="1")

@wf.run
async def review(ctx: Ctx, inv: Invoice) -> Verdict:
    return await ctx.agent(
        clerk,
        brief(ctx.key, inv),
        system=SYSTEM,
        output=Verdict,
        tools=[
            purchase_orders,                      # a view: read by key
            receipts,
            vendor_directory,                     # a @tool: recorded call
            hold.maintained(invoice_id=ctx.key),  # an action: stands while the model keeps choosing it
            email.committed(invoice_id=ctx.key, vendor_id=inv.vendor_id, approve="ap"),
        ],
    )
```

## Problem

The declarations already hold what a model needs: a name, typed arguments, a typed result. What each one means is also fixed: a view read is a premise, a tool call is a recorded answer, an action is an effect behind the gate. But none of that reaches the model without code like this, written again in each example:

| Where | What is hand-written |
|---|---|
| `examples/langchain_invoices/app.py`, `tools_for` | Five `@lc_tool` closures over `ctx`, each one line of real work and a docstring. Bound fields (`invoice_id=ctx.key`) assembled by hand. The string `"Hold requested."`. |
| `examples/mcp_helpdesk/app.py`, `MENU` and `use_tool` | A menu of JSON schemas, an if/elif dispatch by tool name, and separate `TicketChoice` / `MessageChoice` models that exist only to describe "the action's args minus what the body supplies". |
| `examples/late_orders/app.py`, `TOOLS` and the loop | A name-to-tool dict, positional `args: list[str]`, and a model loop. |
| `docs/guide/programming/tools.md`, "An agent loop" | The loop again, with an ownership check on a view read written inline. |

Two things go wrong when this is written by hand. The boilerplate hides the one decision that matters, maintain or commit. And the safety properties are conventions: nothing stops a wrapper from letting the model supply `invoice_id`, or from reading any customer's order.

The LangChain and OpenAI Agents adapters solve the model side (each turn is a recorded tool call) and the approval side. They leave the tool side to the user. `mz_agents.integrations.langchain` says "The agent's tools are LangChain tools written in the body, closing over `ctx`."

## Goals

- Offering a declared view, tool or action to a model is one expression.
- The tool list reads as the answer to "what can this model touch, and which of it is taken back".
- The model never chooses what the case fixes. That is enforced, not a convention.
- One toolbox works with the native loop, a hand-written loop, LangChain and the OpenAI Agents SDK.
- Nothing changes in the engine or the protocol. Everything is built on today's `Ctx`.

## Non-goals

- A general agent framework: no memory, retrieval, multi-agent graphs, streaming or handoffs.
- Fast interactive chat. The guide already says a fast interactive loop is a poor fit, and that holds.
- Replacing the LangChain and OpenAI Agents adapters. They stay, and gain a way to take a toolbox.
- Exposing raw MCP effect tools to a model. MCP effects still go through an `@action` the user writes.

## Design

### Exposures

An exposure is one entry in a model's menu. There are three kinds, and the kind decides what a call does.

| Entry | Model supplies | A call does | Model is told |
|---|---|---|---|
| a `View`, or `view.reader(...)` | the row's key | `ctx.read(view, key, fields=...)` | the row as JSON, or `"no such row"` |
| a `Tool`, or `tool.reader(...)` | the tool's arguments | `await ctx.tool(tool, *args)` | the recorded answer |
| `action.maintained(...)` | the unbound args | `ctx.maintain(action, args)` | `"requested"`, or the result with `wait=True` |
| `action.committed(...)` | the unbound args | `ctx.commit(action, args)` | `"requested"`, or the result with `wait=True` |

A bare `View` or `Tool` in the list is shorthand for its default exposure. A bare `Action` is a `UsageError`: an action has no default, because maintain or commit is the decision the author has to make.

### Names and descriptions

- The model-facing name is the declared name with dots turned to underscores: `payments.hold` is `payments_hold`, `ap.purchase_orders` is `ap_purchase_orders`. `.named("hold_payment")` overrides it. Two entries with one name is a `UsageError`.
- The description is the body's docstring for a tool or action, and the row model's docstring for a view. `describe="..."` overrides it. A missing description is a `UsageError` when the toolbox is built: a model cannot use a tool it has no description of.
- Argument descriptions come from pydantic `Field(description=...)` on the args model, and from the parameter names of a tool.
- A maintained exposure's description has a fixed sentence appended: "This stays in effect only while you keep choosing it." A committed one: "This happens once and is not taken back." The model needs to know which it is as much as the author does.

### Binding

Keyword arguments to `.maintained(...)` and `.committed(...)` bind fields of the action's args model. A bound field is removed from the schema the model sees and merged in at dispatch.

```python
hold.maintained(invoice_id=ctx.key)
# Model sees: {"reason": string}
# Dispatch:   ctx.maintain(hold, Hold(invoice_id=ctx.key, reason=<model's>))
```

This replaces the `TicketChoice` / `MessageChoice` pattern, where a second model is written to describe the first minus the bound fields.

Rules:

- Binding a name that is not a field of the args model is a `UsageError`.
- The model's arguments are validated against the reduced schema. Extra keys are rejected, so a model that sends `invoice_id` anyway gets an error result and the bound value is used on no path.
- **Every field in the action's `key=` must be bound.** The business key is the effect's identity, and the case should fix it. An action whose key the model legitimately completes, such as `helpdesk.send_message` with `key=("order_id", "subject")`, names those fields: `send_message.committed(order_id=ctx.key, customer_id=..., model_keys=("subject",))`. Without `model_keys`, an unbound key field is a `UsageError`. This makes "the model can create as many of these as it can invent subjects" something the author wrote down.
- `tool.reader(carrier=shipment.carrier)` binds a tool's parameters the same way, by name.

Binding happens in the body, per run, because the values come from `ctx.key` and the row. Exposures are cheap value objects, and building them is not a read.

### Views

`view.reader(...)` controls what the model can read and what it sees.

```python
orders.reader(
    allow=lambda row: row.customer_id == ticket.customer_id,
    fields=("status", "total_cents", "tracking_no"),
)
shipments.reader(key=ctx.key)   # the key is bound: a zero-argument tool
```

- `allow` is checked on the row before the model sees it. A row that fails is reported as `"no such row"`, the same as an absent row, so the model cannot probe for existence. The fields `allow` reads are read through `ctx.read` and are premises like any other.
- `fields` is passed to `ctx.read`, so only those columns are premises and only those reach the transcript. This is the "arguments are memo keys" rule from the tools guide applied to the transcript: a volatile column the model sees re-asks the model every time it changes.
- `key=` binds the key. Use it when the case decides which row is relevant.
- A single-row view (`key=None`) is a zero-argument tool.
- A bare `View` in the list reads every field of any key. That is right for reference data, such as `purchase_orders` in the summary, and wrong for per-customer data. A view is exposed bare only if the author means "the model may read any row of this".

A view read through a toolbox is a premise of the run, exactly as `ctx.read` is. When the row changes, the body re-runs, the read returns the new row, and the model is asked again from the turn that saw it.

### Effects

`.maintained(...)` and `.committed(...)` take the binding plus:

- `approve="queue"`: ask a person before declaring. See Approvals.
- `wait=True`: await the effect's handle and give the model what the action returned. The run suspends until the effect confirms. Without it the model is told `{"status": "requested"}`, which is true: the gate sends after the settle window, and the run that declared it does not see the outcome.
- `.maintained` also takes `commit_after=` and `commit_at=`, passed through.

`.maintained` on an action with no `undo=` is a `UsageError` when the exposure is built, the same error `ctx.maintain` raises, moved earlier.

What "the model keeps choosing it" means. The body runs from the top on every run. Recorded model turns replay, so the same tool calls are dispatched and the same effects are declared again. That is what keeps a maintained effect standing. If a premise changes and the model, asked again, does not call `hold_payment`, that run does not declare the hold and the engine undoes it. Nothing new is needed for this: it is `ctx.maintain` behaving as documented. The toolbox makes it the default instead of something each example explains in a docstring.

Effect failures. With `wait=True`, awaiting the handle can raise `EffectFailedError`, `EffectUnknownError` or `EffectSupersededError`. `EffectFailedError` is told to the model as an error result, since choosing another course is the model's job. The other two propagate out of `ctx.agent`: an unknown outcome is for an operator, not a model.

### Approvals

`approve="queue"` asks `ctx.approval` before the effect is declared.

- The request's name is the exposure's name plus the effect's business key, not the model's tool-call ID. `show` is the full args, bound and model-supplied, and all of it is material.
- This differs from the two adapters today, which name the request `"{tool}:{call_id}"`. A call ID comes from the model's answer, so when an earlier turn is asked again, the same decision arrives under a new ID and the reviewer is asked twice. Naming by business key means a re-asked model that reaches the same args keeps the answer already given, and one that reaches other args opens a new request, which is what `material` already does.
- `approved`: the effect is declared. `edited`: it is declared with the edited args, validated against the args model, and the model is told the args that were used. Anything else: nothing is declared and the model is told the call was not made and the outcome.
- Several approval-gated calls in one turn are asked together with `ctx.all`.

### `Toolbox`

```python
kit = Toolbox([purchase_orders, receipts, vendor_directory, hold.maintained(invoice_id=ctx.key)])

kit.menu()                     # [{"name", "description", "input_schema"}, ...]
await kit.call(ctx, name, arguments)    # -> a JSON-able result
await kit.call_all(ctx, calls) # one turn's calls: reads issued together through ctx.all
```

- `menu()` is deterministic: entries in list order, schemas with sorted keys. The menu is part of each model turn's memo key, so an unstable menu would ask the model on every run.
- `call` never raises for something the model did: an unknown name, arguments that fail validation, a row `allow` refuses, a `ToolError`, a rejected approval. Each is an error result the model can read and correct. It raises for what the model cannot fix: `UsageError`, and the unknown and superseded effect outcomes.
- `call_all` collects the `Pending` of every read in the turn and awaits them with `ctx.all`, so a turn with three lookups is one pass through the engine, not three. Effects are declared in the order the model listed them.
- A hand-written loop uses `menu()` and `call_all()` and nothing else. `mcp_helpdesk`'s `MENU` and `use_tool` reduce to those two calls.

### `model()`

A model is already a tool whose body asks for one turn. `model()` is the standard way to write that tool.

```python
clerk = model("llm.clerk", anthropic("claude-opus-5-5", max_tokens=2048), version="1")
ENDPOINT = Endpoint([wf], tools=[clerk, vendor_directory], ...)
```

- `model(name, ask, *, version, retry=None)` returns a `Tool`. `ask` is any `async (request: dict) -> dict`.
- The request is `{"system": str | None, "messages": [...], "tools": [...menu...], "output": schema | None}`. The answer is one assistant turn: a list of `{"type": "text", ...}` and `{"type": "tool_use", "id", "name", "input"}` blocks. This is the shape `mcp_helpdesk` already uses.
- The whole request is the memo key. So the system prompt, the transcript, the menu and the output schema each re-ask the model when they change, with no version bump. `version` covers what the request does not hold: the model and its settings.
- `mz_agents.models.anthropic(model_id, **settings)` returns an `ask`. It carries a digest of the model ID and settings, which `model()` appends to the version, as `McpTool` does with its schemas. Changing the model then re-asks without anyone remembering to bump.
- A stand-in for tests and demos is a plain function passed as `ask`.
- The existing `integrations.langchain.model_tool` and `integrations.openai_agents.model_tool` stay as they are. They record a different request shape, because they carry those frameworks' messages.

`mz-agents` ships one provider adapter, `anthropic`, as an optional extra. Others are a function the user writes or a LangChain model passed through a small `from_langchain(chat_model)` adapter.

### `ctx.agent`

```python
result = await ctx.agent(model, input, *, tools, system=None, output=None, max_turns=8)
```

It is the loop in `mcp_helpdesk`, written once:

```python
messages = [{"role": "user", "content": input}]
for _ in range(max_turns):
    turn = await ctx.tool(model, {"system": system, "messages": messages, "tools": kit.menu(), "output": schema})
    messages.append({"role": "assistant", "content": turn})
    calls = [b for b in turn if b["type"] == "tool_use"]
    if not calls:
        return text_of(turn)
    messages.append({"role": "user", "content": await kit.call_all(ctx, calls)})
raise AgentTurnLimitError(...)
```

- `input` is a string or a JSON-able value. It should hold only what the decision depends on, as `brief()` does in the examples.
- With `output=Verdict`, the menu gains a final tool, `respond`, whose schema is `Verdict`. The loop returns the validated instance when the model calls it. An answer that does not validate is an error result, and the model tries again within `max_turns`. Without `output`, the loop returns the text of the first turn that calls no tool.
- `max_turns` exhausted raises `AgentTurnLimitError`. The body may catch it and return a fallback, as the examples do today with `"gave up"`.
- `ctx.agent` is a method so that it reads like the rest of a body. It is implemented as a function over the public `Ctx` and `Toolbox`, and uses nothing private.

Where it may be called:

- In a workflow body: any exposure.
- In a step: readers and `.committed` only. A `.maintained` exposure in a step raises `UsageError`, as `ctx.maintain` does: a step decides once. The `late_orders` shape, investigate in a keyed step with readers and return a plan that the body acts on, is `ctx.agent` with `output=Plan` inside the step.
- In an iteration of `ctx.each`, for a conversation: one `ctx.agent` call per user turn, with the earlier turns passed as input.

### Using a toolbox with the other frameworks

- `kit.langchain(ctx)` returns `list[BaseTool]`, replacing `tools_for`. Approval-gated entries are handled by the toolbox itself, so `HumanInTheLoopMiddleware` is not needed for them.
- `kit.openai_agents(ctx)` returns `list[FunctionTool]`.
- `McpServer.read_tools()` values are `Tool`s, so they are entries as they are. Their description and input schema come from the server's listing (`McpTool.spec`), not from a docstring.

These are thin: each wraps `kit.call` in the framework's tool type.

## What happens on a re-run

This is the behavior the design relies on, stated once. All of it is what the engine does today.

1. A premise changes: a row a reader returned, or an expired tool answer.
2. The body runs from the top. `ctx.agent` builds the same first request and reads the recorded first turn.
3. Each recorded turn's calls are dispatched again. Readers read current data. Effects are declared again.
4. At the first turn whose request differs, because a reader returned something new, there is no recorded answer. The run suspends, the model is asked, and the body runs again.
5. From there the model may choose differently. Effects it no longer chooses are not declared by that run. Maintained ones are undone. Committed ones already sent stay.

Consequences worth stating in the guide:

- A change to something no reader showed the model re-asks nothing.
- The cost of a change is the turns after the one that saw it. Put the readers most likely to change last in the instructions where that is natural.
- A model that is not deterministic may choose differently when asked again about a small change. Settle windows absorb a decision that flips back. An author who wants a decision fixed puts the agent in a keyed step.

## Safety properties

What the toolbox guarantees, whatever the model emits:

1. A bound field always has the body's value.
2. A key field is model-chosen only where the author listed it in `model_keys`.
3. A reader returns only rows `allow` accepts and only the listed `fields`.
4. Every effect goes through the gate: settle window, budgets, conflicts, checks, idempotency. The toolbox has no path to an action's body.
5. An approval-gated effect is declared only on `approved` or `edited`.
6. Raw MCP tools that change something are not exposable. Only `McpServer.read_tools()` yields entries.

What it does not guarantee: that the model's free-text arguments are sensible. Text a reader returns is untrusted input to the model, and a model that reads a hostile `notes` column can be talked into any call its menu allows. The menu, the bindings, budgets and approvals are the limit on that, which is the reason to make them explicit.

## Testing

- `Toolbox.menu()` and `Toolbox.call` are plain functions of a `Ctx`, tested in `Simulation` like any body.
- `model(...).with_body(script)` scripts turns, as `Tool.with_body` does today.
- Port `mcp_helpdesk` and `late_orders` to the native loop, and `langchain_invoices` to `kit.langchain(ctx)`. Their demos assert the same scenarios and the same model-call counts as now. That is the acceptance test for "no behavior changed".

## Alternatives considered

- **Infer maintain or commit from the action.** An action with `undo=` would default to maintained. Rejected: `ctx.commit` on an action with `undo=` is legitimate and common, and the choice is per use. A silent default hides the question the README teaches people to ask.
- **A static, module-level toolbox with a context object for bindings**, as the OpenAI Agents SDK does with `context=`. Rejected: it needs a second mechanism to say which fields come from context, and the exposure would no longer show its bound values next to the action.
- **Only ship exports to LangChain and OpenAI Agents, with no native loop.** Smaller, but it leaves `mcp_helpdesk` and `late_orders` hand-writing a loop, and makes a third-party framework a requirement for the simplest agent.
- **Run the whole agent inside one `@tool`.** Already rejected in `langchain_invoices`: its effects skip the gate, nothing is undone, and any change re-asks every turn.
- **Let the model see effect outcomes by default.** Rejected as the default because it suspends the run for a settle window per effect. It is `wait=True`.

## Open questions

1. **`ctx.agent` or a free function?** A method adds agent vocabulary to `Ctx`. A function, `agents.run(ctx, ...)`, matches the adapters' `run_agent(ctx, ...)`. The doc proposes the method for readability.
2. **Should `ctx.agent` return more than the output?** The transcript is useful for `ctx.log` and debugging. A result object with `.output` and `.messages` is the alternative to returning the output bare.
3. **What should a turn limit do to effects?** Raising fails the run. Whether effects the earlier turns declared stay held on a failed run needs to be confirmed against the engine before `AgentTurnLimitError` is the default.
4. **Is `model_keys` the right name and the right default?** It is strict by design. The cost is one more argument on actions like `send_message`.
5. **Should a bare `View` be allowed at all?** Requiring `.reader()` always would make "any row, every field" a visible choice, at the cost of the shortest form.
6. **Provider adapters.** Shipping `anthropic` means maintaining it. Shipping none means every user writes `ask`.

## Rollout

1. Exposures and `Toolbox` (`menu`, `call`, `call_all`). Port `mcp_helpdesk`'s `MENU` and `use_tool`.
2. `model()` and `ctx.agent`. Port `late_orders` and the guide's agent loop.
3. `kit.langchain` and `kit.openai_agents`. Port `langchain_invoices` and `payables`.
4. Guide: a "Give a model tools" page under `docs/guide/programming/`, and the pattern page `agent-loop.md` rewritten on `ctx.agent`.
