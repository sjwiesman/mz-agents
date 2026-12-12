# Giving a model tools

This page shows how to offer views, observables and actions to a model with `mz_workflows.agents`, and how to run the model over them. It is for anyone whose workflow lets a model choose what to read and what to do.

A model that chooses needs a tool list, and each tool call it makes has to become a `ctx.rows` read, a `ctx.observe`, a `ctx.maintain` or a `ctx.commit`. An **entry** is one item of that list. You build the entries in the body, from the declarations you already have, and `run_agent` runs the model over them.

On this page, an observable is an external read declared with `@observable`, and a tool is one item of a model's tool list. A tool list holds entries of every kind: views, observables, actions and functions.

```python
from mz_workflows.agents import Commit, Maintain, Read, model, run_agent
from mz_workflows.agents.anthropic import anthropic

clerk = model("llm.clerk", anthropic("claude-opus-5-5"), version="1")


@wf.run
async def review(ctx: Ctx, inv: Invoice) -> Verdict:
    contact = await ctx.observe(vendor_directory, inv.vendor_id)
    result = await run_agent(
        ctx, clerk, f"Review invoice={ctx.key} billed_qty={inv.qty}",
        name="review",
        instructions=SYSTEM,
        output=Verdict,
        tools=[
            Read(purchase_orders, key=inv.po_id, fields=("qty", "unit_price_cents"),
                 description="This invoice's purchase order."),
            Read(receipts, key=inv.po_id, fields=("received_qty",), missing={"received_qty": 0},
                 description="The goods received so far against it."),
            Maintain(hold, bind={"invoice_id": ctx.key}, retract="ap"),
            Commit(email, bind={"invoice_id": ctx.key, "vendor_id": inv.vendor_id, "to": contact},
                   approval="ap"),
        ],
    )
    return result.output


APP = App([wf], observables=[clerk, vendor_directory], actions=[hold, release, email], ...)
```

`run_agent(tools=...)` registers nothing. The views, `@observable`s and actions its entries use are registered on the app as always.

## The entries

| Entry | The model supplies | A call does | The model is told |
|---|---|---|---|
| `Read(view, fields=..., ...)` | the row's key | `ctx.rows(view).get(key)`, at once | the row, or `missing` |
| `Peek(view, fields=..., ...)` | the row's key | `ctx.rows(view).peek(key)`, at once | the row, or `missing`, and that it may be out of date |
| an `@observable`, or `Observe(observable, ...)` | the `@observable`'s arguments | `await ctx.observe`, at once | the recorded answer |
| `Maintain(action, ...)` | the fields you did not bind | records the request | that it is queued |
| `Commit(action, ...)` | the fields you did not bind | records the request | that it is queued |
| `Function(f, bind=..., state=...)`, or a bare `f` | its keyword arguments | runs it, at once | the result it returns |

`Commit` takes `once_per=` as `ctx.commit` does: `"row"` (the default), `"case"` or `"key"`.

A bare `@observable` is an entry. A bare view or action raises `UsageError`: which rows a model may read, and whether an effect is taken back, are choices you write down.

Every entry needs a description. Pass `description=` to the entry, or to the declaration: `view(...)`, `@observable(...)` and `@action(...)` take one. A body's docstring is not used: it is written for the next engineer, not for a model. A function entry is the exception, and its docstring is its description.

An entry is named after the function its `@observable` or `@action` decorates, and a `Read` after the last part of its relation: `hold`, `track_parcel`, `orders`. Pass `name=` for another.

## Bind what the case decides

`bind=` fixes fields of an action's args, or parameters of an `@observable`. A bound field is not in the schema the model sees, and one the model sends anyway is refused.

```python
Maintain(hold, bind={"invoice_id": ctx.key})
# The model sees:  hold(reason)
# Declared:        ctx.maintain(hold, Hold(invoice_id=ctx.key, reason=<the model's>))
```

- **Every field of the action's `key=` must be bound.** The business key says which object the effect acts on, and the case fixes that.
- An action whose key the model completes says so: `model_chooses_key=("subject",)`. The model then decides how many effects there are, so the action must declare a `budget=`.
- Bind recipients. In the example above the body reads the vendor's contact and binds it as `to`, so the model writes the email's text and cannot choose who receives it.
- `Observe(get_customer, bind={"customer_id": order.customer_id})` binds an `@observable`'s parameter the same way. For an observable from `McpServer.observables()` it binds a top-level argument of the server's arguments object.

## Reads

```python
Read(orders, where={"customer_id": convo.customer_id}, fields=("status", "tracking_no"),
     description="One of this customer's orders.")
Read(shipments, key=ctx.key, fields=("status",), description="This order's shipment.")
```

- `key=` binds the key. The model calls the entry with no arguments.
- `where=` names field values a row must have. A row that does not match reads as absent: the model is told the same thing for another customer's order as for one that does not exist.
- `fields=` lists what the model is told, and is required: more reach for a model is written at the entry. Only those and the `where` fields are read, so only they re-run the body. A column that changes often and that the model sees asks the model again each time. To keep a noisy field from asking again, bucket it in `result=`: `result=lambda row: {"stock": "low" if row.qty < 10 else "ok"}` asks again only when the bucket changes.
- `missing=` is what the model is told for an absent row. The default is `"no such row"`.
- `result=` shapes what the model is told: `result=lambda row: f"ordered={row.qty}"`.

`Read(orders, fields=..., description=...)` with neither `key=` nor `where=` lets the model read every row. That suits shared reference data and nothing else.

### Peek: shown, not followed

`Peek(view, fields=..., ...)` takes the same arguments as `Read` and reads with `Rows.peek`: the model is told the row, and a change to it alone does not run the case again. While the turn's calls are answered, the row the model was told stays the one it saw, so a change mid-turn asks nothing again. The next run for another reason, or the next iteration, sends the changed row in the request, so the model is asked again then. The description the model is given says the row may be out of date.

```python
Read(customers, key=ctx.key, fields=("status",), name="customer_status"),
Peek(customers, key=ctx.key, fields=("last_seen",), name="customer_last_seen"),
```

One view may be offered through both, under different names: `Read` for the fields the case follows, `Peek` for the ones it does not. `result=` is the other tool for a noisy field: it changes what the model is told. With `Peek` the model is told everything and the case does not follow it. Peek what the decision may lag on, such as a memory the case writes itself, never what it must follow (see [Runs and reads](../concepts/runs-and-reads.md#keys-and-reads)).

## Effects are declared when the model is done

A `Maintain` or `Commit` call is recorded. `run_agent` declares the recorded requests after the model's final answer.

- **Nothing is sent while the model is deciding.** A run that waits for a model turn or for an approval has declared nothing, so what earlier runs declared is held as it is. See [Decide before you maintain](../concepts/reacting-to-change.md#decide-before-you-maintain).
- **The last request for a business key wins.** A model that opens a ticket as normal and raises it to urgent three turns later asked for one ticket. The helpdesk sees one.
- **A loop that does not finish asks for nothing new.** By default what the case last decided stands. See [When the model does not finish](#when-the-model-does-not-finish).
- **The model is not told an outcome.** It is told the effect is queued. A body that acts on outcomes reads what stands. See [Act on an effect's outcome](#act-on-an-effects-outcome).

What keeps a maintained effect standing is the replay. The body runs from the top on every run, the recorded model turns ask for the same effects, and `run_agent` declares them again. When something the model read changes and the model, asked again, no longer asks for the hold, that run does not declare it and the engine undoes it.

### Act on an effect's outcome

`result.effects` holds the handles of what was declared. Do not await them to find out what happened. Read `confirmed` on each, and return:

```python
result = await run_agent(ctx, planner, brief, name="plan", output=Itinerary, tools=[
    Maintain(book_flight, bind={"trip_id": ctx.key}),
    Maintain(book_hotel, bind={"trip_id": ctx.key}),
])
if result.effects and all(booking.confirmed for booking in result.effects):
    ctx.commit(send_itinerary, Mail(trip_id=ctx.key, itinerary=result.output.summary))
return result.output
```

The run finishes without the mail. `confirmed` is a read: when a booking confirms, the body runs again from recorded answers, and this time it sends the mail. `settled` says whether the effect has any final state, and `state` which one.

Awaiting a handle is wrong here because a run that waits is pending, and a pending run holds what earlier runs declared. That is harmless for an effect that is new. It deadlocks for one that takes another's place:

1. An earlier run booked a hotel. It sells out, and the model, asked again, books another.
2. The new booking has the same business key, so it cannot be sent until the old one is undone.
3. The old one is undone only when a finished run no longer declares it.
4. The body is waiting for the new booking, so the run never finishes.

Nothing is sent and nothing is cancelled. A real model produced exactly this in [`agents/trip`](../../../examples/agents/trip/app.py) before the body was changed to read what stands.

Awaiting a handle is still right for what it returns, once `settled` is true: then it returns the action's result, or raises, at once. Awaiting one that is not settled is safe only when the effect cannot be taking another's place.

An agent run from another agent's function entry declares its effects when its own loop ends, while the outer model is still deciding. Give such an inner agent reads only, and let the outer one ask for effects.

### A model that words things differently

A model asked again after a small change words free text differently. Say which fields are wording with `detail=` on the action:

```python
@action("payments.hold", key=("invoice_id",), undo=release, detail=("reason",))
```

A detail field is carried with the effect and is no part of what the effect is. A hold with another reason is the same hold: nothing is sent, undone or updated, and the reason it was placed with stands. The same goes for the body of a committed email.

A field that is not detail is part of the effect's identity. A model that sets it differently asks for another version of the effect:

- With `update=` on the action, the engine edits the effect in place. A ticket's priority is such a field.
- Without `update=`, the engine undoes the old version and sends the new, as it does for any `ctx.maintain` whose arguments change. A model asked again may pick another value for a reason you did not intend, and for a payment hold the undo and redo is a gap. So let the model choose an identity field only where that is acceptable: otherwise bind the field, list it in `detail=`, or give the action an `update=`.
- For `Commit`, nothing is sent for other args once the effect has happened, and the engine records a notice.

### Guard taking an effect back

When a model stops asking for a maintained effect, the engine undoes it. `retract=` on the entry puts a guard in front of that:

```python
Maintain(hold, bind={"invoice_id": ctx.key}, retract="ap")                       # ask a person
Maintain(hold, bind={"invoice_id": ctx.key}, retract=lambda held: held.reason != "fraud")   # a rule
```

- An `Approval`, or a queue name, asks a person. The effect stands while they decide, and unless they approve.
- A function decides by rule: True lets the effect go, False keeps it.
- Only an effect that happened is guarded. One that was never sent is withdrawn without asking.

Releasing a hold lets money move, and a model can be talked out of a hold by what it reads. An approval on the entry guards asking for the effect. `retract=` guards no longer asking for it. See [Keeping and retracting a decision](standing.md) for the same guard in a body with no model.

## Approvals

```python
Commit(email, bind={...}, approval="ap")
Commit(pay, bind={...}, approval=Approval("ap", timeout=timedelta(hours=4), when=lambda a: a.amount_cents > LIMIT))
```

The request is asked with `ctx.approval` when the model calls the entry. It shows the args the effect is identified by under `args`, the action's `detail=` fields under `detail`, and which fields the model chose.

- **Approved:** the request is recorded.
- **Edited:** the reviewer may change the fields the model chose. The edit is validated as the model's call is: the args' types and constraints, then `check=`, and the business key is computed from the edited args. An edit that changes a bound field, or that does not validate, is refused, and the call is treated as not approved.
- **Anything else:** nothing is recorded. The model is told the call was not made, with the reviewer's note, and may try again.

The answer binds to the entry and the args without their `detail=` fields. A request is named `<entry>:<business key>:<digest of those>`. So the same call made twice, or made again by a model sampled again, is one request and asks once. A call that only rewords a `detail=` field reads the answer already given. A call made after a person turned down equal args in the same run is a new request, named with a count after the digest, so a model that revises only the wording after a rejection asks a person again. A later run's first call of those args reads the first answer, a rejection included, and its revision reads the next.

An approval answers for the args, not for the reasons. The same args reached on a later run, for other reasons, read the answer already given.

## Enforce a security policy

A policy can live in SQL, as a view that lists its conclusions: one row for each thing someone may do. `Policy` turns that view into guards. It evaluates nothing. It reads whether a row is there.

```python
grants = view("hr.worker_authorization", key="grant_id", row=Grant)   # user|domain|permission|worker
can = Policy(grants)

Read(compensation, fields=("salary", "currency"),
     permit=lambda worker: can.permit(user, DOMAIN, "View", worker), description=...)
Commit(set_salary, bind={"requested_by": user}, model_chooses_key=("worker_id",),
       check=can.check(lambda change: can.permit(user, DOMAIN, "Modify", change.worker_id)))

can.guard(set_salary, lambda change: can.permit(change.requested_by, DOMAIN, "Modify", change.worker_id))
```

The view can be as involved as SQL allows. In [`agents/hr`](../../../examples/agents/hr/demo.py) a `WITH MUTUALLY RECURSIVE` view closes an organization tree, and the access list joins it with role assignments, security groups and domain policies: a manager may view the pay of the workers in their organization and every organization under it.

- **`permit=` on a `Read`** needs the grant before the row is read. Without it the model is told `missing`, as for a row that is not there, and the row is not a dependency of the run.
- **`check=can.check(...)` on `Maintain` and `Commit`** needs the grant when the model asks. Without it the model is told it is not permitted. It is an ordinary `check=`, which gets the turn's `ReplayCtx` and so may read.
- **`Policy.guard(action, ...)`** needs the grant again when the effect would be sent. It is the action's [`hold_while`](actions.md#hold-effects-while-a-check-fails) check, so it applies to every effect of the action, whoever declared it, and fails closed.

A grant is read like any row, so the policy is live:

- A body that read or asked under a grant runs again when the grant goes. A request waiting for approval leaves the reviewers' queue, and the model is told it is not permitted.
- An effect that waits at the gate is held when its grant goes, and sent if the grant returns. This covers what a re-run cannot: a finished turn of a conversation does not run again.
- **In a conversation, what was read under a grant is not shown once the grant goes.** `run_agent` checks, for the messages it is given, each grant a tool result was read under, once per grant however many results name it, and copies the transcript only when one has gone. A result whose grant has gone is withdrawn from what the model is shown, and so is everything after it that the model wrote or a tool told it, in later exchanges too: its text and the inputs of its tool calls become a marker, its thinking blocks are dropped, and every later tool result becomes a marker, read under a grant or not, since a function entry may return what it was called with. A person's own messages stay, and every tool call keeps its result. Without this a model could repeat a salary from its own transcript after the manager lost access to it.
- The withdrawal is conservative: it also withdraws answers that did not use the read. And it changes only what the model is shown from now on. What the model already said to a person, and effects already sent, are not taken back.

What it cannot do:

- A reply that was sent stays sent.
- The engine's record still holds what was read: the transcript in a sealed turn's state and in the recorded model requests. Withdrawal governs what a model is shown, not what is stored.
- It guards the agent. A person or program with their own access to the database is not stopped by it.
- A view has one key column, so the access list builds its key from its parts. A part that contains the separator names no grant.

## A function as an entry

```python
async def quote(r: ReplayCtx, bound: dict, state: None, *, warehouse: str) -> tuple[str, None]:
    """Quote shipping from one of our warehouses to this order's address."""
    if warehouse not in WAREHOUSES:
        raise Refused(f"{warehouse} is not one of our warehouses")
    order = r.rows(orders, fields=("ship_zip",))[bound["order_id"]]
    return f"service={(await r.observe(quote_shipping, warehouse, order.ship_zip))['service']}", state

Function(quote, bind={"order_id": order_id})
```

A function entry is the escape hatch: two reads merged into one answer, a result shaped by code, a rule checked before a call, another agent asked. It is called as `f(r, bound, state, **arguments)` and returns `(result, state)`:

- `r` is the turn's [`ReplayCtx`](../reference/ctx.md#replayctx-continue-and-stop). It reads, observes and asks for approval. It declares nothing: what a model asks to do is an effect entry.
- `bound` is `bind=`: what the case decides, such as the order it quotes for. The model supplies the keyword-only parameters.
- `state` is what the last call returned, `state=` for the first: what the function learns across the loop. Keep it JSON-able.

A turn whose request, reads and tool states are those an earlier run recorded is not run again, so a function must depend only on its arguments, what it reads through `r`, `bound` and `state`. Never let it change a value it closes over. Raise `Refused` to tell the model why a call was not made.

A `check=` that takes three arguments, `(r, args, states)`, is given every function entry's state by name. In [`agents/supervisor`](../../../examples/agents/supervisor/app.py) the refund check reads the findings `hand_off` keeps:

```python
def only_found(r: ReplayCtx, refund: Refund, states: dict) -> str | None:
    if [refund.invoice_id, refund.amount_cents] in states.get("hand_off", []):
        return None
    return "Refused: refund only an overcharge the billing specialist found."
```

For a rule on one effect entry alone, a two-argument `check=` is simpler: `Maintain(pay, ..., check=lambda r, a: "Refused: not the invoiced amount." if a.amount != owed else None)`.

## What the model can get wrong

`Toolbox.call` answers everything a model can cause with an error result the model reads and can correct: an unknown tool name, arguments that do not validate, a bound field it tried to set, a key that is not one, an `@observable` call that failed, a call a reviewer did not approve. None of them fails the run.

A failed `@observable` call tells the model only that the call failed. The observable's own error text is logged with `ctx.log`. Pass `Observe(observable, show_errors=True)` when the text is meant for the model, such as a query's syntax error.

## The model

```python
clerk = model("llm.clerk", anthropic("claude-opus-5-5"), version="1")
```

`model(name, ask, *, version)` is an `@observable` that asks a model for one turn. Register it with `App(observables=[...])`.

- The whole request is what an answer is recorded by: the instructions, the transcript, the tool specs and the output schema. Change one and the model is asked again, with no version bump.
- `version` covers what the request does not hold. `anthropic(model, **settings)`, in the `anthropic` extra, digests the model ID and its settings into the version for you.
- `ask` is any `(request) -> answer`, sync or async. For a test, pass a plain function. `mz_workflows.agents.testing.scripted` builds one from a script.
- A refusal, or an answer cut off at `max_tokens`, is an error answer, and `run_agent` raises `ObservableError`.

**Editing a description, the instructions, an entry list or the output model asks the model again.** They are all part of the request, so a recorded answer no longer matches. When this reaches a live case depends on its code version. Each case runs the version the workflow's rollout assigns it, and keeps it until a rollout moves it. Serve the new prompt as a new `code_version` beside the old one: `mz-workflows rollout plan` invokes it for each live case and counts the turns it would ask again as `observations asked again` (`calls_reasked`), and `rollout apply`, optionally with `--canary` or `--drain`, moves the cases. Replacing the only app of a workflow and restarting the runtime moves every live case at once, with no plan. See [Deploying](../operations/deploying.md).

## `run_agent`

```python
result = await run_agent(ctx, model, input, name="...", tools=[...], instructions=None, output=None,
                         max_turns=8, on_limit=...)
```

| Field | Is |
|---|---|
| `result.output` | the validated `output=` instance, or the model's final text |
| `result.history` | the transcript, a [`History`](loops.md#history-a-long-sequence-stored-once). Pass it back as `input`, with a new message appended, to continue |
| `result.effects` | the handles of the effects declared. Read `confirmed` on them: [do not await them](#act-on-an-effects-outcome) |
| `result.usage` | token counts summed over the turns |
| `result.completed` | False when the loop reached `max_turns` |

`input` should hold only what the decision depends on. It is the first thing every turn's request contains.

`name` names the loop: its turns are the transitions of [`ctx.fold(name)`](loops.md#ctxfold-a-state-folded-through-a-pure-transition), so it must be unique where the loop is awaited. Each run reuses every turn an earlier run of the case recorded whose request, tool reads and tool states still hold. A run after a new model answer runs the turn the answer completes and the one that asks next, and a changed row runs the turns from the first that read it. A turn that asks a person for approval always runs. The entries are part of what a turn is recorded by, with the values their functions capture; an entry setting that is not data, a declaration or a function, such as an open client, makes every turn run.

Where it may be called:

- **A workflow body:** any entry.
- **A step:** every entry but `Maintain`: `ctx.maintain` raises `UsageError` in a step, which decides once. Give the step `output=Plan` and maintain from the plan in the body.
- **An iteration of `ctx.each`:** any entry, as `ctx.maintain` allows there. One call per user message, with the earlier history as input, is a conversation.
- **A function entry of another agent:** pass it the `r` it is given. Its entries may read and observe, and it declares nothing.

### When the model does not finish

A model can loop. At `max_turns` the loop raises `AgentTurnLimitError`, and nothing the model asked for in this run is declared.

`AgentTurnLimitError` is a [`NoDecision`](standing.md#decide-nothing). Left uncaught, the run decides nothing: what the case last decided stands, its effects and its output, a warning is logged, and the case stays live. That is so wherever the loop ran. From a step, an iteration or another agent's function entry, the error goes on to the body, and the whole run decides nothing.

To decide something else:

- **`on_limit=value`** returns `value` as the output, with `completed` False. The run declares nothing the model asked for, so what an earlier run maintained is taken back, subject to the entries' `retract=` guards. Use it for a step that should seal with a fallback plan, a conversation turn that owes a reply, or a specialist whose failure the supervisor should read.
- **Catch it** and return or raise what you want. A run that raises another error fails, which freezes the case's effects and marks the case failed until something the run read changes.

## Take a decision away from the model

`approval=` guards a model asking for an effect, and `retract=` guards it no longer asking. Where an effect should not be the model's to place or to release at all, give it no `Maintain` entry. Run it in a step with `output=Plan`, and declare the effects from the plan in the body, by rule:

```python
@wf.run
async def rescue(ctx: Ctx, late: LateOrder) -> Plan:
    shipment = ctx.rows(shipments, fields=("status",))[ctx.key]
    plan = await ctx.step(investigate, ctx.key, shipment.status)   # run_agent(..., output=Plan) inside
    if plan.kind == "reship":
        ctx.maintain(reserve, Reservation(order_id=ctx.key, warehouse=plan.warehouse))
    return plan
```

What a model reads is untrusted text. A row, an `@observable` answer or an MCP result can carry instructions, and a model may follow them. The entries are the limit on what it can then do: bindings fix who and what an effect acts on, `where=` what it can read, a budget how often, an approval whether. None of them reads the text a model writes.

## A hand-written loop

`run_agent` is a small loop over a `Toolbox`. A body that needs its own loop uses the toolbox directly:

```python
kit = Toolbox([Observe(get_customer, bind={"customer_id": order.customer_id}), Maintain(create_ticket, bind={...})])
for _ in range(MAX_TURNS):
    content = (await ctx.observe(LLM, {"instructions": SYSTEM, "messages": messages, "tools": kit.specs(), "output": None}))["content"]
    calls = [b for b in content if b["type"] == "tool_use"]
    if not calls:
        await kit.declare(ctx)
        return text_of(content)
    results = await kit.call_all(ctx, [(c["name"], c["input"]) for c in calls])
    ...
```

- `specs()` is the tool list to show the model.
- `call_all(ctx, calls)` runs one turn's calls, and `tool_result(call_id, result)` makes the block to show the model for each. The reads, `@observable` calls and approvals of a turn are asked for together, in one pass through the engine.
- `await declare(ctx)` declares what the model asked for, then applies the entries' `retract=` guards. When the model did not finish, `return ctx.keep().output` instead.

Build a `Toolbox` in the body, once per run. It holds that run's requests.

## Examples

- [`agents/invoices`](../../../examples/agents/invoices/app.py): the example on this page, with a rejected email, a reworded hold, and a person agreeing to release it.
- [`agents/helpdesk`](../../../examples/agents/helpdesk/app.py): MCP reads as entries, a hand-written loop, a customer profile that tries to steer the model, and a model that never finishes.
- [`agents/late_orders`](../../../examples/agents/late_orders/app.py): the model in a step, returning a plan the body acts on, and an investigation that never finishes.
- [`agents/assistant`](../../../examples/agents/assistant/app.py): a conversation, one `run_agent` call per message.
- [`agents/hr`](../../../examples/agents/hr/app.py): a security policy as a recursive view, enforced on what the model reads and asks for, and followed live.
- [`agents/trip`](../../../examples/agents/trip/app.py): a saga driven by a model. Bookings are maintained effects, compensated leg by leg as the model re-plans, with the itinerary mailed once what stands is confirmed.

## Related

- [Observables](observables.md), for `@observable`, memoization and writing a model call by hand
- [Choosing maintain or commit](maintain-or-commit.md)
- [Asking people](approvals.md)
- [Steps](steps.md) and [Loops](loops.md)
- `mz_workflows.agents.langchain` and `mz_workflows.agents.openai_agents`, to run those frameworks' agents in a body
