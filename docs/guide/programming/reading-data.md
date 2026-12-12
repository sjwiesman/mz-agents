# Reading data

This page shows how to read rows from your own tables, and events sent to a case. It is for anyone whose workflow decides on data other systems write.

A read is a subscription. When a value the body read changes, the run is **rolled back** and the engine runs the body again on the new data. You write no poller and no change handler. See [Reacting to change](../concepts/reacting-to-change.md).

## Declare a view

A **view** binds a relation for point reads by one key column. Its row is a pydantic model, and the model's fields are the columns you can read.

```python
from pydantic import BaseModel
from mz_workflows import view


class Order(BaseModel):
    total_cents: int
    tracking_no: str | None


class Payment(BaseModel):
    open_chargeback: bool
    refunded_cents: int


class Policy(BaseModel):
    auto_limit_cents: int
    fraud_review_over_cents: int


orders = view("support.orders", key="order_id", row=Order)
payments = view("payments.payment_state", key="order_id", row=Payment)
policy = view("support.refund_policy", key="policy_id", row=Policy)
```

- `relation` is the relation's name in Materialize, usually replicated from your operational database.
- `key` is the column that identifies a row. Every view has one. A table that holds a single row, such as a policy, still needs a key column, such as a `policy_id`, for workflows to read the row by.
- `row` is a pydantic model with at least one field. Do not list the key column in it.

Declare views once, at module level, and pass every view your workflows read to `App(views=[...])`. Several views may read one relation with different models, but a relation has one key.

## Read a row

`ctx.rows(view)` reads a keyed view like a dict, as of the snapshot. `.get(key)` returns the row, or `None` if there is none, and `key in` tells whether it exists. Both return at once.

```python
order = ctx.rows(orders).get(ticket.order_id)
if order is None:
    return Remedy(kind="escalate", rationale="unknown order")
if ticket.customer_id in ctx.rows(vip_customers):
    ...
```

`rows[key]` is for a row the body cannot go on without. While the row is absent, the run ends **pending**, and the body runs again when the row appears.

```python
order = ctx.rows(orders)[ticket.order_id]          # waits for the order row
```

Use `rows[key]` when the row is sure to arrive, such as an order replicated a moment after its ticket. Use `.get(key)` when absence is a fact you act on.

A policy table with one row reads the same way, by its key:

```python
rules = ctx.rows(policy)["default"]
```

## Read only the fields you need

Each field you read is its own key. A change to a column you did not read re-runs nothing. Pass `fields=` to read a subset:

```python
flag = ctx.rows(payments, fields=("open_chargeback",))[ticket.order_id]
if flag.open_chargeback:
    ...
```

The returned instance holds only those fields. Reading another raises `AttributeError`. This matters for rows that change often: a body that reads only `open_chargeback` does not re-run when `refunded_cents` changes.

## What a read costs and what it buys

Every read is recorded with the value seen. The engine compares recorded reads with current values continuously, so a run that read a value that has since changed is rolled back within one pass of the dataflow. Two consequences:

- **Wide fan-out.** A change to a row many cases read, such as the single policy row, re-runs every case with a live read of it. Read such rows inside a [step](steps.md) to confine the fan-out to cases whose step is not yet fixed.
- **Your own effects.** After an effect happens, your reads show the world as the effect left it. If you decide to refund because `refunded_cents` is zero, the refund itself changes that field and reverses your decision. Make such decisions inside a step. The `changes=` declaration on an action lets the SDK catch the mistake. See [Declaring effects](actions.md#declare-what-an-action-changes).

## Read events

Events are messages your application sends to one case with `Client.send(workflow, case_id, name, payload)`. `send` returns once the event is stored, and the runtime then publishes it at the end of the case's events of that name, a moment later. `ctx.events(name)` returns every published payload of that name, oldest first, as a read-only sequence. Events one client sends are published in the order it sent them, and once a body has seen an event, every later run sees it at the same place.

```python
if ctx.events("closed"):
    return ctx.end("closed")
```

The events are read as the body uses them: `len` and a truth test read only how many there are, and an index reads only the stored page of 32 events that holds it. A new event re-runs the body, which sees the whole sequence again. Derive state from all of it, not from "the latest" event. To process each event once, iterate with [`ctx.each`](loops.md), which reads only the events its fixed iterations have not consumed. To wait for the first event of a name, use [`ctx.signal`](timers-and-waiting.md#wait-for-an-event).

## Errors

`ctx.rows` raises `UsageError` when the view is not registered on the app, or when a field is not a field of the row model. Iterating `ctx.rows(view)` raises `TypeError`: a run depends only on the keys it reads.

## Related

- [Runs and reads](../concepts/runs-and-reads.md)
- [Reacting to change](../concepts/reacting-to-change.md)
- [Reference: `view`](../reference/declarations.md#view-function), [`ctx.rows`](../reference/ctx.md#ctxrows), [`ctx.events`](../reference/ctx.md#ctxevents)
