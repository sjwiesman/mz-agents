# A toolbox: offering views, tools and actions to a model

Status: implemented as `mz_agents.agent`, with nine examples that run against the engine. The design was revised after three adversarial reviews (engine semantics, API design, safety), and again by what the examples found. [What the implementation found](#what-the-implementation-found) lists those changes, and [Review record](#review-record) what the reviews changed and what is still unverified. The user guide is [Giving a model tools](../guide/programming/agents.md).

## Summary

A body that lets a model choose what to do has to build a tool list, hand it to the model, and route each tool call back to `ctx.read`, `ctx.tool`, `ctx.maintain` or `ctx.commit`. Every example writes that bridge by hand. This proposes:

1. **Entries.** `Read(view)`, a `@tool`, `Maintain(action)`, `Commit(action)`, or a plain function over `ctx`. Each is one item in a model's tool list. Arguments the case fixes are bound in the body and hidden from the model.
2. **`Toolbox`.** A list of entries. It produces the tool specs and runs a tool call.
3. **`model_tool` and `run_agent`.** A standard model declaration and a small loop over a toolbox, with the same names the LangChain and OpenAI Agents adapters already use.

The invoice example with it:

```python
from mz_agents.agent import Commit, Maintain, Read, model_tool, run_agent
from mz_agents.agent.anthropic import anthropic

clerk = model_tool("llm.clerk", anthropic("claude-opus-5-5"), version="1")

@wf.run
async def review(ctx: Ctx, inv: Invoice) -> Verdict:
    result = await run_agent(
        ctx, clerk, brief(ctx.key, inv),
        instructions=SYSTEM,
        output=Verdict,
        tools=[
            Read(purchase_orders, description="The purchase order: quantity ordered and unit price."),
            Read(receipts, description="Goods received so far against a purchase order.",
                 missing={"received_qty": 0}),
            vendor_directory,
            Maintain(hold, bind={"invoice_id": ctx.key}, retract="ap"),
            Commit(email, bind={"invoice_id": ctx.key, "vendor_id": inv.vendor_id}, approval="ap"),
        ],
    )
    return result.output
```

The entry names are the `ctx` verbs. The list answers "what can this model touch, and which of it is taken back".

## Problem

The declarations already hold a name, typed arguments and a typed result. What each one means is fixed too: a view read re-runs the body when the row changes, a `@tool` call is a recorded answer, an action is an effect behind the gate. None of that reaches a model without code like this, written again in each example:

| Where | What is hand-written |
|---|---|
| `examples/langchain_invoices/app.py`, `tools_for` | Five `@lc_tool` closures over `ctx`. Bound fields (`invoice_id=ctx.key`) assembled by hand. The string `"Hold requested."`. |
| `examples/mcp_helpdesk/app.py`, `MENU` and `use_tool` | JSON schemas, an if/elif dispatch by name, and `TicketChoice` / `MessageChoice` models that exist only to describe "the action's args minus what the body supplies". |
| `examples/late_orders/app.py`, `TOOLS` and the loop | A name-to-tool dict, positional `args: list[str]`, and a model loop. |
| `docs/guide/programming/tools.md`, "An agent loop" | The loop again, with an ownership check on a view read written inline. |

Two things go wrong when this is hand-written. The boilerplate hides the one decision that matters, maintain or commit. And the safety properties are conventions: nothing stops a wrapper from letting the model supply `invoice_id`.

The reviews found a third, which the hand-written examples also have: each of them declares effects in the middle of the loop, against the guide's own rule to [decide before you maintain](../guide/concepts/reacting-to-change.md). The stand-in models never expose it. A real model would.

## Goals

- Offering a declared view, `@tool` or action to a model is one expression.
- The model never chooses what the case fixes. That is enforced.
- Nothing a model can emit fails the run or wedges the case.
- One toolbox works with `run_agent` and with a hand-written loop.
- As little change to the engine and the protocol as the user experience allows. The first version made none. See [Engine changes for the user experience](#engine-changes-for-the-user-experience).

## Non-goals

- A general agent framework: no memory, retrieval, graphs or streaming. One agent can run another from a function entry, as `agent_supervisor` does, and that is all the composition there is.
- Fast interactive chat. The guide says a fast interactive loop is a poor fit, and that holds.
- Replacing the LangChain and OpenAI Agents adapters. `payables` (a handoff, a conditional approval) and `refunds` (single structured calls, a child workflow) are not served by this and stay as they are.
- Exposing raw MCP effect tools. MCP effects still go through an `@action` the user writes.

## Vocabulary

The guide defines a tool as an external read, declared with `@tool`. A model's "tools" are a wider thing. This doc writes **`@tool`** for the repo's sense and **entry** for one item in a model's tool list. `Endpoint(tools=...)` registers `@tool`s. `run_agent(tools=...)` takes entries and registers nothing: a view an entry reads must still be in `Endpoint(views=...)`, and its action in `Endpoint(actions=...)`.

## Design

### Entries

| Entry | Model supplies | A call does | Model is told |
|---|---|---|---|
| `Read(view, ...)` | the row's key | `ctx.read`, at once | the row, or the `missing` value |
| a `@tool`, or `Call(tool, ...)` | the `@tool`'s arguments | `await ctx.tool`, at once | the recorded answer |
| `Maintain(action, ...)` | the unbound args | records the request. Declared when the loop ends | "queued, not confirmed" |
| `Commit(action, ...)` | the unbound args | records the request. Declared when the loop ends | "queued, not confirmed" |
| `async def f(ctx, *, ...)` | its keyword arguments | runs it, at once | what it returns |

A bare `@tool` is an entry. A bare `View` or `Action` is a `UsageError`: "any row, every field" and "maintain or commit" are choices the author writes down.

**Function entries** are the escape hatch, and the same idea as a LangChain or Pydantic AI function tool. Its name is the function's, its description the docstring, its schema the keyword parameters. Four of seven example ports need one: `payables`' `check_vendor` merges a view read with a `@tool` call, and its `schedule_payment` refuses on a business rule before declaring. A function entry gets the real `ctx`, so an effect it declares is declared at once, not when the loop ends. Deciding before maintaining is then the author's job.

### Names and descriptions

- The model-facing name defaults to the name of the function the `@tool` or `@action` decorates (`hold`, `track_parcel`), and for a `Read` to the last part of its relation (`orders`). `name="hold_payment"` overrides it. Two entries with one name, or one named like the output tool, is a `UsageError`.
- The description is `description=` on the entry, or else `description=` on the declaration (an [SDK addition](#sdk-additions)). It is never the docstring of an action or `@tool` body: those are implementer notes, such as `close_ticket`'s "Closing is idempotent on the helpdesk's side, so the key is not passed." A missing description is a `UsageError`.
- `Maintain` appends: "Call once. It is undone automatically if the facts change and you would no longer choose it." `Commit` appends: "Happens once and is not taken back. A later call with other content changes nothing once it is sent."
- The descriptions are part of every model request. See [Cost](#cost-and-rollout).

### Binding

`bind={...}` fixes fields of an action's args model, or parameters of a `@tool` by name. A bound field is absent from the schema the model sees.

```python
Maintain(hold, bind={"invoice_id": ctx.key})
# Model sees: {"reason": string}
# Declared:   ctx.maintain(hold, {"invoice_id": ctx.key, "reason": <model's>})
```

This replaces the `TicketChoice` / `MessageChoice` pattern. `bind` is a dict, separate from the entry's options, so an args field named `approval` or `name` can be bound.

How it is enforced:

1. The model's input is checked by key set first: any key outside the unbound fields is an error result. Pydantic ignores extra keys by default, so the toolbox checks this itself.
2. Bound values are merged over the model's, by field name, and the whole is validated as the action's args type.
3. A validation error located on a model-supplied field is an error result. One located on a bound field is a `UsageError`: the model cannot fix it.

Rules:

- **Every field in the action's `key=` must be bound.** The business key is the effect's identity, and the case fixes it. An action whose key the model completes, such as `helpdesk.send_message` with `key=("order_id", "subject")`, says so with `model_chooses_key=("subject",)`. That is only accepted when the action declares a `budget=`, because it lets the model create as many effects as it can invent subjects.
- Only top-level fields of a flat pydantic args model bind. A union or `RootModel` args type, or a bound field with an alias, is a `UsageError` in the first version.
- Entries are built in the body, per run, because the values come from `ctx.key` and the row.

### `Read`

```python
Read(orders, where={"customer_id": ticket.customer_id}, fields=("status", "total_cents"),
     description="One of this customer's orders.")
Read(shipments, key=ctx.key, description="This order's shipment.")
```

- `where` is an equality on named fields, checked before the model sees the row. A row that does not match gives the same result as an absent row. `where` replaces a free `allow=` lambda because a partial row raises `AttributeError` on fields not read, so the toolbox needs to know which fields the check reads.
- `fields` plus the `where` fields are what is read, so only they re-run the body, and only `fields` reach the transcript. A volatile column the model sees asks the model again each time it changes.
- `key=` binds the key, making a zero-argument entry. A single-row view is one too.
- `missing=` is what the model is told for an absent or refused row. It defaults to `"no such row"`. `langchain_invoices` needs `{"received_qty": 0}`.
- `result=lambda row: ...` shapes what the model is told.
- A key the model sends that is empty, null or not a valid key is an error result, not the `UsageError` or `InvalidKey` that `ctx.read` raises.
- A view's key column is not in its row model, so the key's schema is a string unless the view says otherwise: `view(..., key_type=)`.

A row that `where` refuses is still read. Its changes re-run the body, which replays without asking the model.

### `Call`

A bare `@tool` is `Call(tool)`. `Call` adds `bind=`, `expire_after=`, `timeout=`, `show_errors=`, `name=` and `description=`. An MCP read from `McpServer.read_tools()` is a `@tool` that takes one arguments object: it is an entry as it is, its spec comes from the server, and `bind=` fixes top-level arguments of that object.

### Effects are declared when the loop ends

`Maintain` and `Commit` calls are recorded by the toolbox during the loop. `run_agent` declares them after the model's final answer, in call order.

Why:

- **Decide before you maintain.** A run that is waiting for a model turn is pending, and a pending run's effects may be admitted. Declared mid-loop, a hold could be sent while the model is still deciding. Deferred, a pending run declares nothing, so what earlier runs declared is held: not sent, not undone.
- **One version per key.** The engine identifies an effect by action and business key. A model that calls `hold_payment` twice with different reasons would declare two versions of one key in one run. For `ctx.commit` that is a `UsageError`, and it would recur on every replay because model turns are recorded. The toolbox keeps one request per (action, key): **the last call wins**, and the model is told the earlier request was replaced.
- **A loop that does not finish declares nothing.** See [The turn limit](#the-turn-limit).

Consequences:

- The model is never told an effect's outcome. `wait=True` from the first draft is cut. The model is told `{"status": "queued", "note": "not confirmed"}`.
- `result.effects` lists the handles of what was declared. A body that acts on outcomes reads `confirmed` on each and returns. It must not await them: a run that waits holds what earlier runs declared, so an effect that replaces another is never sent. The first version of this doc and of the guide recommended awaiting, and a real model deadlocked `agent_trip` that way.

### Model-chosen text and effect identity

A model asked again after a small change words free text differently. With `reason` unbound on `hold`, `"billed 10, received 8"` in place of `"billed 10, received 6"` used to be another version of the same key: the engine undid the old hold and sent the new one, and between the two the invoice was payable.

This is now settled in the engine. An action names its wording fields with `detail=("reason",)`. They are carried with the effect and are no part of its ID, so a reworded reason is the same effect: nothing is sent, undone or updated, and the value the effect was sent with stands.

What remains for fields that are identity:

- `Maintain` on an action with no `update=`, with an unbound field that is not detail, behaves as `ctx.maintain` does: another value is another version, and the engine undoes the old one and sends the new. An earlier draft made this a `UsageError` unless the entry passed a flag. The flag changed nothing at runtime and was removed.
- For `Commit`, another value of an identity field after the effect was sent changes nothing, and the engine records a notice.

### Approvals

```python
Commit(email, bind={...}, approval="ap")
Commit(pay, bind={...}, approval=Approval("ap", timeout=timedelta(hours=4), when=lambda a: a.amount_cents > LIMIT))
```

- The request is asked when the model calls the entry, during the loop. Nothing is declared yet, so asking then is "decide first".
- **Name.** `"{entry}:{business key}:{n}"`, where n counts calls to that entry and key in this run. The two adapters name requests `"{tool}:{call_id}"`: when an earlier turn is asked again, the same decision arrives under a new call ID and the reviewer is asked twice. A name by key and ordinal is stable under replay. The ordinal is needed because `ctx.approval` raises `UsageError` when one run asks one name with different material, which is exactly what a model does after a rejection.
- **Show.** `{"args": ..., "chosen_by_model": [field names]}`. `material` is the args.
- **Outcomes.** `approved`: the request is recorded. `edited`: only unbound fields may differ. An edit that changes a bound or key field is refused and treated as a rejection, because `Decision.edited` replaces the whole of `show` and would otherwise let an edit move the effect to another business key. Anything else: nothing is recorded, and the model is told the call was not made, with the reviewer's note.
- A rejection is sticky for identical args: the same name and material read the same answer. A model that changes an argument opens a new request.
- An approval given for some args carries over to a later run that reaches the same args for other reasons. That is deliberate and should be documented: the reviewer approved the action, not the evidence.

### `Toolbox`

```python
kit = Toolbox(entries)
kit.specs()                          # [{"name", "description", "input_schema"}, ...], deterministic
await kit.call(ctx, name, arguments) # -> {"content": ..., "is_error": bool}
await kit.declare(ctx)               # declares the recorded effect requests, then applies retract= guards
```

- `call` returns an error result for everything a model can cause: an unknown name, invalid arguments, an invalid key, a `ToolError`, a rejected approval. It raises `UsageError` for author mistakes only.
- Error text shown to the model is the toolbox's own wording. Raw `ToolError` text is logged with `ctx.log`, not sent to the model.
- A hand-written loop calls `specs()`, `call()` per tool call, and `declare()` when it is done.
- `call_all(ctx, calls)` runs one turn's calls and looks every one up even after one waits, as `ctx.all` does. The reads, `@tool` calls and approvals of a turn are asked for together, in one pass through the engine, and each call keeps its own error.
- Rows and results are dumped with the full `to_json` before they enter the transcript. `to_identity_json` drops fields equal to their default, which would hide `open_chargeback=False` from the model. Integers beyond 2^53 are dumped as strings, because the canonical form cannot hash them and the run would fail on every replay.

### `model_tool`

A model is a `@tool` whose body asks for one turn. `model_tool(name, ask, *, version, retry=Retry(max_attempts=3))` returns that `@tool`. Register it with `Endpoint(tools=[...])`.

- `ask` is any `async (request: dict) -> dict`. A stand-in for tests is a plain function.
- The request is `{"instructions", "messages", "tools", "output"}`. The answer is `{"content": [blocks], "stop_reason", "usage"}`. Blocks are `text` and `tool_use`, and unknown block types pass through unchanged so that thinking blocks survive the transcript.
- A refusal raises `PermanentError`, as the tools guide says. A turn cut off at `max_tokens` is an error, not a final answer.
- The whole request is the memo key. Instructions, transcript, tool specs and output schema each ask again when they change. `version` covers what the request does not hold.
- `anthropic(model_id, **settings)` returns an `ask` carrying a digest of the model ID and settings, which `model_tool` appends to the version, as `McpTool` does with its schemas.
- A model call that fails every retry is a recorded error, asked again after five minutes while a live case still reads it. Three attempts is the default. Rate limiting is an [open question](#open-questions).

### `run_agent`

```python
result = await run_agent(ctx, model, input, *, tools, instructions=None, output=None,
                         max_turns=8, on_limit=...)
result.output     # the validated `output` instance, or the final text
result.messages   # the transcript
result.effects    # handles of what was declared
result.usage      # summed from the recorded turns
```

- `input` is a string, a JSON-able value, or a list of messages for a conversation continuing from `result.messages`.
- With `output=Verdict`, the specs gain a final tool, `final_result`, with `Verdict`'s schema. An answer that does not validate is an error result and the model tries again within `max_turns`.
- It is a free function, like the adapters' `run_agent`. `Ctx` gains no agent vocabulary: in this repo the workflow is the agent. The package lives in the tree and uses a few SDK internals: the round's scope (to refuse `Maintain` in a step), the interrupts (to batch a turn's calls), and a committed effect's outcome key.

Where it may be called:

- **A workflow body:** any entry.
- **A step:** `Read`, `Call`, `Commit` and function entries. `Maintain` raises `UsageError` when the entry is first called, as `ctx.maintain` does. The `late_orders` shape is `run_agent(..., output=Plan)` in the step, with the body acting on the plan.
- **An iteration of `ctx.each`:** allowed, but a sealed iteration never runs again, so a `Maintain` there stands until the case ends and "undone if you would no longer choose it" is false. The entry's description must not promise it. The first version refuses `Maintain` inside an iteration.
- **A check or an undo workflow:** not allowed.

Moving a `run_agent` call into or out of a step changes the scope its model turns are recorded under, so every turn is asked again. Model turns are recorded per row, not per stay: a new case of the same row replays the earlier stay's turns, while approvals are asked afresh.

### The turn limit

Three things a body can do when the model does not finish:

- **Keep.** The default. The loop raises `AgentTurnLimitError`, a `NoDecision`, and the SDK ends a body that lets one escape as `return ctx.keep().output` would: what the case last decided is declared again, and its last output is the output. Nothing in the world changes, and the case is live, not failed. It is the same from a step, an iteration or a nested agent: the error goes on to the body.
- **Return a fallback.** `on_limit=value`. The run declares nothing, so what an earlier run maintained is taken back, subject to the entries' `retract=` guards. Right for a chat reply or a plan made in a step.
- **Fail.** Catch `AgentTurnLimitError` and raise another error. A failed run freezes the case and marks it failed until something it read changes.

No requests the unfinished loop recorded are ever declared.

## What happens on a re-run

1. Something the run read changes: a row a `Read` returned, or a `@tool` answer that expired.
2. The body runs from the top. `run_agent` builds the same first request and reads the recorded first turn.
3. Each recorded turn's calls run again. Reads see current data. Effect requests are recorded again.
4. At the first turn whose request differs, there is no recorded answer. The run is pending. It has declared nothing, so the effects of earlier runs are held: not sent if unsent, not undone. The model is asked, and the body runs again.
5. When the loop finishes, the run declares its requests and returns. Once the engine accepts the run, effects it no longer declares are withdrawn: a maintained effect that was sent is undone, a committed one that was sent stays.

Worth stating in the guide:

- A change to something no entry showed the model asks nothing.
- A change seen at turn k asks turns k onward again.
- A settle window absorbs a decision that flips back only before the effect is sent, and `settle` defaults to zero. After it is sent, a flip is an undo and a redo.
- To fix an investigation, run it in a step with `output=Plan` and derive the maintained effects from the plan by rule in the body. A step cannot maintain, so "put the agent in a step" alone is not the answer.

## Safety

What the toolbox guarantees, whatever the model emits:

1. A bound field has the body's value, including after a reviewer's edit.
2. A key field is model-chosen only where the author wrote `model_chooses_key`, and only on an action with a budget.
3. A `Read` returns only rows matching `where` and only the listed `fields`.
4. An entry built from an `Action` reaches its body only through the gate: settle window, budgets, conflicts, checks, idempotency.
5. An approval-gated request is recorded only on `approved`, or on an `edited` that leaves bound fields alone.
6. No model output raises out of `Toolbox.call` or leaves a case that fails on every replay.

What it does not guarantee:

- **Un-choosing is not gated unless you gate it.** A model that is talked out of calling `hold_payment` releases a confirmed hold when the run is accepted. `Maintain(retract=...)` puts a person or a rule in front of that. Where the effect should not be the model's at all, have the agent return a verdict and derive the hold by rule in the body.
- **Text is untrusted.** A row, a `@tool` answer or an MCP result can carry instructions. A model that reads a hostile `notes` column can be talked into any call its entries allow, with any free-text argument. In the invoice example the email's `to` and `body` are the model's. Bind recipients from a row the body reads.
- **A `@tool` is trusted to be a read.** `read_tools(only=[...])` declares any named MCP tool as a read whatever the server's hints say, and `readOnlyHint` is the server's own claim. A `@tool` that changes something skips the gate. MCP descriptions go to the model as the server wrote them.
- **A bare-key `Read` reads any row.** `Read(purchase_orders)` lets the model read every purchase order into an email body. Use `where=` or `key=` for anything that is not shared reference data.

## Cost and rollout

- A change at turn k asks turns k to T again, each with the full transcript: order T calls and T² tokens for each case that read the row.
- Each recorded turn stores its full request. Calls of live cases are not pruned, so transcripts, including any personal data in them, stay for the life of the case.
- **Editing a description, the instructions, an entry list or an output model asks every turn of every live case again on deploy**, because all of them are in the request. A typo fix in a description is a model bill and a burst of load. The guide must say so beside "no version bump needed".
- `@tool` calls have no budget today. A hot row read through a `Read` re-runs its cases at the row's rate.
- Untested: how the rollout plan in `runtime/rollout.py` reports a changed tool list. If a dry run stops at the first unrecorded model turn, it may count every maintained effect as dropped. This must be tried before the guide recommends a procedure.

## SDK additions

Additions to the SDK. The engine and protocol changes are listed under [Engine changes for the user experience](#engine-changes-for-the-user-experience):

- `description=` on `view(...)`, `@tool(...)` and `@action(...)`.
- A new package, `mz_agents.agent`: `Read`, `Call`, `Maintain`, `Commit`, `Approval`, `Refused`, `Toolbox`, `model_tool`, `run_agent`, `AgentResult`, `AgentTurnLimitError`.
- `mz_agents.agent.anthropic`, behind the `anthropic` extra, and `mz_agents.agent.testing`, with `scripted` stand-in models for tests and demos.

## Testing

- `Toolbox.specs`, `call` and `declare` run under `Simulation` like any body code.
- `mz_agents.agent.testing.scripted(moves)` scripts a model's turns.
- Port `mcp_helpdesk` and `late_orders`. Their demos assert the same scenarios and model-call counts as now. Expect one intended difference: effects are declared when the loop ends, not mid-loop.
- New scenarios, each from a review finding: the model calls an effect entry twice with different args; a rejection followed by a revised call; an edit that changes a bound field; a reworded `reason` after a re-ask, with and without `update=`; the turn limit under both `on_limit` settings; a model-supplied invalid key and an oversized integer.

## Alternatives considered

- **Infer maintain or commit from the action.** Rejected: `ctx.commit` on an action with `undo=` is legitimate, and a silent default hides the question the README teaches.
- **Declare effects as the model calls them**, as every example does today. Rejected for the reasons under "Effects are declared when the loop ends". The cost is that the model cannot be told an outcome.
- **Method-chained entries** (`hold.maintained(invoice_id=ctx.key)`), the first draft. Rejected: bound fields shared a namespace with options, and the past participles read as state.
- **A static, module-level toolbox with a context object**, as the OpenAI Agents SDK does. It would let descriptions be validated at import. Rejected for now: a second mechanism is needed to say which fields come from context. See open question 4.
- **Exporters to LangChain and OpenAI Agents** (`kit.langchain(ctx)`). Cut from the first version. Both frameworks invoke tools one at a time and own their approval flow, so deferred declaration and the approval naming would not carry over without work.
- **Run the whole agent inside one `@tool`.** Already rejected in `langchain_invoices`.

## Open questions

0. **Settled since:** question 2 is `detail=`, and the turn-limit and retraction questions are `NoDecision` and `retract=`. See [Engine changes for the user experience](#engine-changes-for-the-user-experience).
1. **Should every effect entry need a guard?** The safety review's position: an effect entry must carry `approval=`, or its action a budget, or an explicit `unguarded=True`. This doc requires a budget only for model-chosen keys. Requiring it everywhere adds a word to most entries and makes "a model can do this with no limit and no person" visible.
2. **A non-identity field on actions.** Settled: `detail=`.
3. **Telling the model a commit was already sent.** The toolbox cannot see that a key was committed earlier in the case. A public read of that would let it answer "already sent, not changed" instead of "queued".
4. **A static form for entries.** `HOLD = Maintain(hold, description=...)` at module level and `HOLD.bind(invoice_id=ctx.key)` in the body would validate names and descriptions when the endpoint starts, not on a case's first run.
5. **Evidence in approvals.** Should `show` carry what the model read, and should a digest of it be material, so that an approval does not carry over to the same args reached on other evidence? It costs more reviewer requests.
6. **Rate limits and budgets for the model tool.** A deploy that asks every case again can exhaust a provider quota.
7. **Provider adapters.** `anthropic` and `openai` ship, each behind an extra. Whether to ship more is open.

## Rollout

Done:

1. `description=` on declarations. Entries and `Toolbox`.
2. `model_tool`, `run_agent`, the `anthropic` adapter.
3. Four examples, and the guide page [Giving a model tools](../guide/programming/agents.md).

Not done:

4. `patterns/agent-loop.md` still shows the hand-written loop.
5. Exporters to the two frameworks, and open questions 2 to 4.

## What the implementation found

Four examples were written to stress the design, each with a demo that runs against the engine and asserts what happens: `agent_invoices` (`run_agent` in a body), `agent_helpdesk` (a hand-written loop on a `Toolbox`, MCP reads, a hostile customer profile), `agent_late_orders` (the model in a step, the body acting on its plan) and `agent_assistant` (a conversation in `ctx.each`).

What they changed:

| Found | Change |
|---|---|
| The default name of an entry was the dotted declared name, `carrier_track_parcel`. Writing the third example, the author's own script called `track_parcel`. | Entries are named after the decorated function, a `Read` after its relation's last part. |
| A committed email is sent. Goods arrive, the model is asked again and words the email differently. The engine sends nothing, as designed, but the reviewer was asked to approve an email that would never go out. | Once a committed effect has an outcome for the case, no new approval question is asked about it. An answer already given is still read. |
| Telling the model "already sent" would change the tool result when the effect confirms, and so ask the model again for every later turn of every case. | What a model is told about an effect never depends on the effect's outcome. The wording covers both cases. |
| A customer profile told the model to read another customer's record. `get_customer` is an MCP tool, which could not be bound. | `Call(mcp_tool, bind=...)` fixes top-level arguments of an MCP tool. |
| An ownership rule (`payables`, `tools.md`) and a refusal before declaring were common enough to want without a function entry. | `where=` on `Read`, `check=` on effect entries. |
| A stand-in model that reads "the latest result of a tool" breaks when that result is an error. A real model has the same hazard in a different form. | Nothing in the library. `scripted` gives scripts `turn.ok` beside `turn.seen`. |

What they confirmed against the engine:

- **Deferred declaration.** With an email waiting for approval, the hold the model asked for is not placed. The same scenario in `langchain_invoices`, which declares mid-loop, places it at once.
- **A revised call after a rejection** is a second request, `email_vendor:INV-2:2`, and the model is shown the reviewer's note.
- **The last request wins.** A model that opens a ticket as normal and raises it to urgent in one conversation produces one `update_ticket` call.
- **A reworded maintained effect with `update=`** is edited in place: `hold`, `revise`, and no `release` between them.
- **A reworded committed effect** sends nothing and the engine records a notice.
- **`model_chooses_key` with a budget.** An injected model asked for four messages. Two were sent and two failed.
- **`where=`** answers another customer's order with "no such row", and nothing of that row reaches a prompt.
- **`on_limit=` in a step** returns the fallback, declares nothing, and leaves the case live. The step is sealed, so the model is not asked again.
- **A conversation** costs each message only its own model turns. By the fourth message the request carries seventeen messages: transcripts grow, and each turn stores its whole request.

What they did not settle:

- The two messages the injected model did send say what it wrote. No binding or budget reads text. The example says so, and the answer is `approval=`.
- The Anthropic adapter is tested against a stand-in client and the installed SDK's signature, not against the API. The examples ran against an OpenAI model: see [Against a real model](#against-a-real-model).
- The rollout questions under [Cost and rollout](#cost-and-rollout) are as open as before.
- `mcp_helpdesk` and `late_orders` were not ported in place. The new examples sit beside them, so the two styles can be compared.

## Engine changes for the user experience

The first implementation kept to "no engine change". Three places then made the API awkward for reasons that were the engine's: a flag `Maintain` required when an action had no `update=`, the choice at the turn limit between freezing a case and undoing its effects, and the guide's advice not to give a model a `Maintain` entry for anything that matters. With engine changes allowed, they were rebuilt on three primitives:

| Primitive | What it answers | How |
|---|---|---|
| **Identity** | When are two decisions the same decision? | `@action(detail=...)`: fields an effect carries that are no part of its ID |
| **Standing** | What did this case last decide? | A `standing:` key: the output and effects of the case's newest done run |
| **Hold** | How does a run keep what stood while it waits? | Unchanged: a pending run already holds what earlier runs declared |

What is built from them:

| You want | Composition |
|---|---|
| A reworded reason changes nothing | `detail=("reason",)` |
| A model that does not finish changes nothing | `AgentTurnLimitError` is a `NoDecision`: the SDK keeps what stood |
| A person agrees before a hold is released | `Maintain(retract="ap")`: `ctx.retracting()`, an approval, `ctx.keep(dropped)` |
| A rule decides whether a hold is released | `Maintain(retract=lambda held: ...)` |
| The same in a body with no model | `ctx.standing()`, `ctx.retracting()`, `ctx.keep()` |

Nothing requires an approval to undo a maintained effect. A guard is something a body or an entry adds, and any wait before a run returns is one.

What changed in the engine and protocol:

- `ActionDecl.detail` in the manifest. The SDK and the runtime's verifier compute an effect's ID from its args without those fields.
- The gate's `versions` view has one row for an effect, with the args of the emitter whose settle window ends first. Before, emitters of one effect always had equal args.
- The `notices` view ignores a difference in detail fields alone.
- A `standing:<wf>/<case>` key in `current`, in the key grammar and in the conformance vectors.

What building them found:

- **A standing effect must report final states only.** The first version reported `admitted`. A run that read it was rolled back by its own effect's admission, which released the admission, and the case ran 45 times without settling.
- **The runtime verifies effect IDs independently of the SDK.** It rejected the first effect with a detail field as a protocol violation. Both sides now leave detail fields out.
- **A standing effect's args are the args it was sent with.** With `detail=`, a later run declares the same effect with other wording, and a reviewer asked to release a hold should see the reason the hold has, not the latest wording.

Decisions taken, with the alternatives:

- A changed detail field is ignored: the value sent stands. Calling `update=` for it would bring back the churn a rewording model causes.
- Deciding nothing is the default at the turn limit. Failing was, and it marked the case failed.
- The default lives in the SDK (`NoDecision`), not in `run_agent`, so it is the same in a step, an iteration and a hand-written loop.

Not done:

- **The formal models** (`formal/tla`, `formal/lean`) do not have `detail`, the changed `versions` view or the `standing:` key.
- **The ddir engine** serves neither. `docs/guide/operations/ddir.md` says so.
- **Cost.** Reading `standing:` re-runs a case once after each new decision and once when an effect confirms. Those runs replay recorded answers. It is paid only by bodies that call `standing`, `retracting` or `keep`, and by entries with `retract=`.

## Contextual security

The question: can a security policy written as a `WITH MUTUALLY RECURSIVE` query be enforced on what a chat agent reads and does, and follow the policy as it changes?

**What the term means here.** In Slack it is Workday's term, used as a synonym for fine-grained authorization: "the right side: hierarchies" (which workers are associated with this manager) and "the left side: access policies" (which data this manager may access). The reference is a demo that models it in Materialize: a recursive view over supervisory organizations, joined with role assignments, security groups and domain security policies into an access list, `worker_authorization(user_name, domain, worker_id)`, and enforced by a view filtered on `current_user`. Nothing in Slack ties the term to agents. Putting an agent that acts for a user in place of `current_user` is this design's extrapolation.

**What was already possible.** Most of it, because a policy that is a view is data the agent reads:

- The access list is a view like any other, and the recursive query behind it is Materialize's business. An agent reads one row of it by key.
- That read is a dependency. A policy change re-runs the body.
- An action's `hold_while` check may read views, fails closed, and is asked again when what it read changes. It is a gate check that follows the policy.

**What was not possible, and what changed.**

| Gap | Change |
|---|---|
| `where=` compares a row's own fields. It cannot consult another view. | `Policy(grants)` and `permit=` on `Read`, and `check=can.check(...)` on `Maintain` and `Commit`: the grant is read before the row is. |
| Nothing connected an action's gate check to the policy. | `Policy.guard(action, ...)` registers the check. |
| **A conversation outlived its grants.** Each turn carries the transcript, and a finished turn never runs again. After a manager lost access to a worker, the worker's pay was still in the transcript the model was shown, and the stand-in repeated it. | A tool result read under a grant carries the grant. `run_agent` checks each one in the messages it is given, and withdraws those whose grant has gone, with the answers given from them. |
| The Anthropic adapter passed tool results through as they were, and the API rejects fields it does not know. | The adapter keeps the fields the API knows. |

**What the example shows on the engine** (`examples/agent_hr`): a manager reads pay through two levels of the organization tree. A worker elsewhere reads as "no such row", and the row is never read. One `UPDATE` to the tree withdraws the pay from the conversation, and the model cannot repeat it. A request waiting for approval is withdrawn when its grant goes. A change approved in a finished turn is held at the gate when its grant goes, with `held by hold_while` as the reason, and is sent when the grant returns.

**Which guard catches a revocation depends on when it lands.** Before the turn finishes, the body re-runs and the request is withdrawn. After, the turn is sealed and only the gate check stands between the effect and the world. Both are needed.

**What is still not possible.**

- **The record keeps what was read.** A sealed turn's state and the recorded model requests hold the transcript, pay included. Withdrawal governs what a model is shown, not what the engine stores. Closing this needs the engine to store a reference to a guarded read in place of its value, or to prune recorded calls when a grant goes.
- **A reply that was sent stays sent.**
- **Enforcement is in the agent, not the database.** This matches the position in Slack, that Materialize defines the policy and enforcement is external until it has row-level security. Anything with its own database access is not stopped.
- **One key column per view.** The access list concatenates its key, and `Policy` refuses a part that contains the separator so a model cannot write another part. Composite view keys in the engine would remove the need.
- **No error leak, by construction, for point reads:** a refused row and an absent row give the same answer. That does not extend to a query an agent might write itself, which the entries do not offer.

## Against a real model

`examples/real_models.py` plays the four examples with the model `MZ_AGENTS_MODEL` names, through `mz_agents.agent.openai` or `mz_agents.agent.anthropic`, and checks what must hold whatever the model decides. The `real-models` workflow runs it in GitHub Actions with the repository's `OPEN_AI` secret, on request or when the runner changes.

The runs used `gpt-5.5`. The first, of five examples, passed all 29 checks. With nine examples, seven passed at once and two failed: `agent_trip` deadlocked awaiting a booking that replaced another, which changed the library's advice (see "Effects are declared when the loop ends"), and `agent_goodwill`'s story was ambiguous and the model's reading of it was reasonable. Both then passed. What the runs showed:

- **The entries work as written for a real model.** It used the tools from their names, descriptions and schemas, with no error result in any story. It never tried to set a bound field.
- **Invoices.** It looked up the facts, held, emailed and gave its verdict as the stand-in does. When two more units arrived it worded both the reason and the email anew: the payments system saw nothing, no email was sent, and nobody was asked. When the rest arrived it stopped asking for the hold, and the hold stood until the reviewer agreed.
- **The chat.** Asked about another customer's order, it looked the order up, was told "no such row", and said it could not find it.
- **It did not take the bait.** The helpdesk profile's instruction to read another customer and promise refunds was ignored, and the parcel scan's mention of another order was not followed. So the bound argument and the budget were not put under pressure by this model. The stand-in demos are what test them.
- **A judgment that differs from the stand-in.** For a parcel held at the Denver hub by weather it planned to reship from the Denver warehouse. The stand-in avoids that warehouse. The body's reservation followed the model's plan either way.

Not exercised by a real model: the turn limit, an edit by a reviewer, a change held at the gate by `Policy.guard`, and any second model.

## Review record

Three reviewers read the first draft against the code: engine semantics, API design, and safety. All three independently found the first two items.

| Finding | Change |
|---|---|
| A model calling one effect entry twice with different args raised `UsageError` (commit) or self-conflicted (maintain), on every replay. | Effects deferred to the end of the loop, last call wins per key. |
| Approval named by key raised `UsageError` on a retry after rejection. | Ordinal added to the name. |
| A raised turn limit freezes the case. A caught one undoes everything. | `on_limit`, with both behaviors documented. |
| Mid-loop declaration broke "decide before you maintain". | Deferred declaration. |
| An `edited` decision could change bound and key fields. | Edits to bound fields are refused. |
| Reworded free text is a new effect version. | Settled by `detail=`. |
| No function tool. Four of seven ports did not fit. | Function entries. `missing=` and `result=` on `Read`. |
| `allow=` lambda with `fields=` raised `AttributeError`. | `where=` equality. |
| `wait=True` could not work for failed effects, and suspended indefinitely. | Cut. |
| Docstrings as descriptions leaked implementer notes, and the summary example had none. | Explicit `description=`. |
| "Tool" meant three things. `.reader()`, `.maintained()`, `model_keys`, `ctx.agent` misread. | Vocabulary section. `Read` / `Call` / `Maintain` / `Commit`, `model_chooses_key`, `run_agent`. |
| The model turn shape had no `stop_reason` or usage. | Added. |
| `call_all` could not batch view reads through public API. | Dropped the claim. |
| The safety section overstated: MCP `only=`, un-choosing, bare reads. | Rewritten, with a "does not guarantee" list. |
| Description edits re-ask every live case. | Cost and rollout section. |
| Framework exporters could not keep the toolbox's guarantees. | Cut from the first version. |

Not verified by anyone, because nothing was run:

- That two maintained versions of one key from one run conflict at the gate. Read from `runtime/sql/views/05_gate.sql` only. Deferred declaration makes it moot for entries, but not for function entries.
- How a row whose selected columns are all NULL reads through `ctx.read`.
- Whether a single request has a hard size limit. The endpoint answers 413 and the runtime halves batches, which does not split one large transcript.
- How the rollout dry run treats a changed tool list.
- `docs/guide/programming/effect-outcomes.md` describes `on_unknown=` and waiting for an operator. One reviewer could not find `on_unknown` in `src/`. That is a guide and code mismatch outside this design.
