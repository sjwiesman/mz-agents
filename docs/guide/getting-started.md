# Getting started

This page takes you from an empty directory to a running workflow, a case you can watch, and a passing test. It is for Python developers trying mz-workflows for the first time, and it takes about one sitting.

mz-workflows runs *materialized agents*. A materialized agent is an async Python function that reads data, decides, and declares the actions its decision calls for. When data it read changes, the engine runs it again and brings its actions in line with the new decision: an action declared with `ctx.maintain` stays in effect only while the decision keeps asking for it, and one declared with `ctx.commit` happens once and stays. You write a materialized agent as a `Workflow`, and each instance of it is a *case*. [How it works](concepts/how-it-works.md) explains the model, and [Compared with durable workflows](concepts/compared.md) explains why it differs from Temporal, Restate or DBOS.

You will build a workflow that acknowledges support tickets. Each new row in a tickets table starts a case. The case asks a model to classify the message and sends the customer one acknowledgement. The [tutorial](tutorial.md) then grows the same domain into a refund workflow.

## Prerequisites

- **Python 3.13 or newer.** The examples use [uv](https://docs.astral.sh/uv/). Plain `pip` and a virtual environment work too.
- **Materialize.** mz-workflows keeps all of its state, and makes all of its decisions, inside a Materialize database. For development, run the Materialize emulator in Docker:

  ```
  docker run -d --name mz-workflows-dev -p 16875:6875 materialize/materialized:v26.47.0
  ```

  `mz-workflows dev` connects to the URL in `MZ_URL`, or to `postgresql://materialize@localhost:16875/materialize` when `MZ_URL` is unset, which is where the command above listens. If nothing answers there, it exits with a one-line message that includes this `docker run` command.
- **A SQL client**, such as `psql`, to create tables and insert rows. Materialize speaks the Postgres wire protocol, so any Postgres client works.

## Install

mz-workflows installs from a clone of its repository. In a new project, add it as a path dependency:

```
uv init my-support && cd my-support
uv add ../mz-workflows        # the path to your clone
uv add --dev pytest
```

The package provides the `mz_workflows` Python module and the `mz-workflows` command.

## Project layout

A project needs one module that declares an `Endpoint`, which is the object that serves your workflows to the engine. A layout that works:

```
my-support/
  pyproject.toml
  support/
    __init__.py
    app.py        # views, actions, observables and workflows, and ENDPOINT
  tests/
    test_app.py
```

The commands below run from `my-support/`, and `mz-workflows` imports `support.app` from the working directory.

## Create the table cases come from

A workflow reads data through *views*: declarations that bind an existing relation for reads by key. The relations must exist before the engine deploys. Create the tickets table:

```
export MZ_URL=postgresql://materialize@localhost:16875/materialize
psql "$MZ_URL" -c "CREATE SCHEMA support" \
               -c "CREATE TABLE support.open_tickets (case_id text, order_id text, customer_id text, body text)"
```

In production this relation is usually a source replicated from another team's database. To the workflow it makes no difference.

## Write the first workflow

`support/app.py`:

```python
from datetime import timedelta
from typing import Literal

from pydantic import BaseModel

from mz_workflows import Ctx, Endpoint, NotIdempotent, Workflow, action, observable, view


class Ticket(BaseModel):
    order_id: str
    customer_id: str
    body: str  # Written by the customer: untrusted.


class Category(BaseModel):
    kind: Literal["damaged", "not_received", "other"]


class Ack(BaseModel):
    case_id: str
    customer_id: str
    body: str


# Each row of support.open_tickets is one case, identified by its case_id column.
tickets = view("support.open_tickets", key="case_id", row=Ticket)
wf = Workflow("acknowledge", cases=tickets, grace=timedelta(0))


@action("support.ack", key=("case_id",), settle=timedelta(seconds=5), idempotency=NotIdempotent())
async def send_ack(args: Ack, idempotency_key: str) -> None:
    print(f"to {args.customer_id}: {args.body}")  # Stands in for a mail client.


@observable("llm.classify", version="fake-1")
async def classify(prompt: str) -> Category:
    """Stands in for a model, deterministically."""
    text = prompt.lower()
    if "cracked" in text or "broken" in text:
        return Category(kind="damaged")
    if "never arrived" in text:
        return Category(kind="not_received")
    return Category(kind="other")


def classify_prompt(ticket: Ticket) -> str:
    return f"Classify this support message. Untrusted customer text:\n<<<{ticket.body}>>>"


@wf.run
async def acknowledge(ctx: Ctx, ticket: Ticket) -> str:
    category = await ctx.observe(classify, classify_prompt(ticket))
    await ctx.commit(
        send_ack,
        Ack(case_id=ctx.key, customer_id=ticket.customer_id, body=f"We got your message about a {category.kind} order."),
    )
    return ctx.end(category.kind)


ENDPOINT = Endpoint([wf], actions=[send_ack], observables=[classify], views=[tickets], code_version="v1")
```

What each part does:

- `view(...)` binds `support.open_tickets` for reads by `case_id`, with `Ticket` as the row type. Only the model's fields are read.
- `Workflow("acknowledge", cases=tickets)` makes every row of the view a *case*: one instance of the workflow, which lasts while the row is in the view. The row is the case's input, and `ctx.key` is its row key.
- `@wf.run` marks the *body*, an ordinary async function. Each *run* executes it from the first line. The engine runs it again whenever something it read changes.
- `@observable(...)` declares an external read, here a stand-in for a model. `ctx.observe(...)` calls it and returns the answer validated into `Category`, the observable's return type. The answer is recorded, so a later run of the case gets the same answer without a second call.
- `@action(...)` declares a side effect. `ctx.commit(...)` *declares* an effect of it that happens one time: once sent, it is a fact. The engine sends it through a *gate*, after it has stayed declared for its settle window of 5 seconds. `key=("case_id",)` says which business object the effect acts on, so one ticket gets one acknowledgement however many times the body runs. [Effects](concepts/effects.md) explains each parameter.
- `return ctx.end(category.kind)` ends the case, with `category.kind` as its result. A body that returns a plain value keeps its case live: the value is the case's current outcome, and the body runs again when something it read changes.
- `Endpoint(...)` lists everything the engine needs to know, and `code_version` names this version of the code.

An acknowledgement is a decision at a moment, so the body commits it. An effect that should hold only while its reason holds, such as access or a hold on an account, is *maintained* instead: `ctx.maintain(...)` declares it, and the engine undoes it when a later run stops declaring it or the ticket's row leaves the view. [Choosing maintain or commit](programming/maintain-or-commit.md) shows how to decide.

[How it works](concepts/how-it-works.md) explains why the body runs more than once and why that is safe.

## Run it

```
uv run mz-workflows dev support.app:ENDPOINT
```

`mz-workflows dev` deploys the engine into the schema `agents`, runs the runtime listening on a free local port, and connects a worker serving your endpoint to it, all in one process. It prints one line when it is ready:

```
serving ['acknowledge'] to the runtime at ws://127.0.0.1:53817, engine in schema agents of postgresql://...
```

The runtime has the worker run `classify` the first time a case asks, and records the answer. To ask a real model, replace the observable's body with a call to it, for example through the Anthropic Python SDK, and bump `version` so answers recorded by the stand-in are not reused. [Observables](programming/observables.md#call-a-model) shows how.

## Open a ticket and watch the case

In a second terminal, with the same `MZ_URL`, insert a ticket:

```
psql "$MZ_URL" -c "INSERT INTO support.open_tickets VALUES ('case-1', 'o-1', 'cust-1', 'The lid arrived cracked')"
```

Once the acknowledgement's 5 second settle window has passed, the first terminal prints it:

```
to cust-1: We got your message about a damaged order.
```

Ask the engine how the case ended. It ended with `ctx.end`, so its status is `done` and its output is the value it ended with:

```
psql "$MZ_URL" -c "SELECT workflow, case_id, status, output FROM agents.case_results"
```

```
  workflow   | case_id | status |  output
-------------+---------+--------+-----------
 acknowledge | case-1  | done   | "damaged"
```

And see the effect it sent:

```
psql "$MZ_URL" -c "SELECT action, key, state FROM agents.effect_state"
```

The `support.ack` effect is `confirmed`.

To see what a case is waiting for while it runs, ask `why`:

```
uv run mz-workflows why acknowledge case-1
```

Insert another ticket and run `why` at once. It reports that the case waits on the acknowledgement at the gate, inside its settle window. [Operations](operations/index.md) describes `why` and the other commands.

Stop the process with Ctrl-C. Nothing is lost: every case, answer and effect is in the database, and the next `mz-workflows dev` picks up where this one stopped. To start over, `uv run mz-workflows reset --yes` drops the engine schema and all its state. It leaves your own tables alone.

## Write the first test

You can test a workflow without Materialize. `run_step` runs a body once, in memory, exactly as the endpoint would, with rows and answers you supply. It returns a `StepRun` with the run's `status` (`"done"`, `"pending"` or `"failed"`), its `output`, the `effects` it declared, and the `requests` nothing answered.

`tests/test_app.py`:

```python
from mz_workflows.testing import run_step
from support.app import Category, Ticket, classify, send_ack, wf

TICKET = Ticket(order_id="o-1", customer_id="cust-1", body="The lid arrived cracked")


def test_declares_one_acknowledgement() -> None:
    run = run_step(wf, TICKET, answers={classify: Category(kind="damaged")})
    assert run.status == "pending"  # it waits for the acknowledgement's outcome
    [ack] = run.effects_of(send_ack)
    assert ack.body == "We got your message about a damaged order."


def test_returns_the_category() -> None:
    run = run_step(wf, TICKET, answers={classify: Category(kind="damaged"), send_ack: None})
    assert run.status == "done" and run.finished and run.output == "damaged"
```

`run.finished` is true when the run returned `ctx.end(value)`, and `run.output` is then `value`.

`answers` maps what the body waits on to its answer. An observable answers every call of that observable. An action answers an awaited effect of that action with the action's result.

```
uv run pytest
```

`mz_workflows.testing` has two more observables. `check_stable` checks that an effect, once it happens, does not change what the body declares. `Simulation` runs the real engine and runtime against a scratch database on a compressed clock, for tests of timing and interleavings. The [tutorial](tutorial.md#stage-7-test-the-chargeback-interleaving) writes a `Simulation` test, and [Programming](programming/index.md) covers all three.

## Next

- The [tutorial](tutorial.md) builds a refund workflow that waits for people, issues refunds, and reverses them when a chargeback arrives.
- [How it works](concepts/how-it-works.md) explains the model behind what you just ran.
