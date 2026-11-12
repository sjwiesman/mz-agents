# Getting started

This page takes you from an empty directory to a running workflow, a case you can watch, and a passing test. It is for Python developers trying mz-agents for the first time, and it takes about one sitting.

You will build a workflow that acknowledges support tickets. Each new row in a tickets table starts a case. The case asks a model to classify the message and sends the customer one acknowledgement. The [tutorial](tutorial.md) then grows the same domain into a refund workflow.

## Prerequisites

- **Python 3.13 or newer.** The examples use [uv](https://docs.astral.sh/uv/). Plain `pip` and a virtual environment work too.
- **Materialize.** mz-agents keeps all of its state, and makes all of its decisions, inside a Materialize database. For development, run the Materialize emulator in Docker:

  ```
  docker run -d --name mz-agents-dev -p 16875:6875 materialize/materialized:v26.47.0
  ```

  `mz-agents dev` connects to the URL in `MZ_URL`, or to `postgresql://materialize@localhost:16875/materialize` when `MZ_URL` is unset, which is where the command above listens. If nothing answers there, it exits with a one-line message that includes this `docker run` command.
- **A SQL client**, such as `psql`, to create tables and insert rows. Materialize speaks the Postgres wire protocol, so any Postgres client works.

## Install

mz-agents installs from a clone of its repository. In a new project, add it as a path dependency:

```
uv init my-support && cd my-support
uv add ../mz-agents        # the path to your clone
uv add --dev pytest
```

The package provides the `mz_agents` Python module and the `mz-agents` command.

## Project layout

A project needs one module that declares an `Endpoint`, which is the object that serves your workflows to the engine. A layout that works:

```
my-support/
  pyproject.toml
  support/
    __init__.py
    app.py        # views, actions and workflows, and ENDPOINT
    fake.py       # a deterministic model for development
  tests/
    test_app.py
```

The commands below run from `my-support/`, and `mz-agents` imports `support.app` from the working directory.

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

from mz_agents import Ctx, Endpoint, NotIdempotent, Workflow, action, view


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
wf = Workflow("acknowledge", cases=tickets)


@action("support.ack", key=("case_id",), settle=timedelta(seconds=5), idempotency=NotIdempotent())
async def send_ack(args: Ack, idempotency_key: str) -> None:
    print(f"to {args.customer_id}: {args.body}")  # Stands in for a mail client.


def classify_prompt(ticket: Ticket) -> str:
    return f"Classify this support message. Untrusted customer text:\n<<<{ticket.body}>>>"


@wf.run
async def acknowledge(ctx: Ctx, ticket: Ticket) -> str:
    category = await ctx.model(classify_prompt(ticket), output=Category)
    await ctx.act(
        send_ack,
        Ack(case_id=ctx.key, customer_id=ticket.customer_id, body=f"We got your message about a {category.kind} order."),
    )
    return category.kind


ENDPOINT = Endpoint([wf], actions=[send_ack], views=[tickets], code_version="v1")
```

What each part does:

- `view(...)` binds `support.open_tickets` for reads by `case_id`, with `Ticket` as the row type. Only the model's fields are read.
- `Workflow("acknowledge", cases=tickets)` makes every row of the view a *case*: one instance of the workflow. The row is the case's input, and `ctx.key` is its case ID.
- `@wf.run` marks the *body*, an ordinary async function. Each *run* executes it from the first line.
- `ctx.model(...)` asks a model and returns the answer validated into `Category`. The answer is recorded, so a later run of the case gets the same answer without a second call.
- `@action(...)` declares a side effect. `ctx.act(...)` *declares* an effect of it. The engine sends it once, through a *gate*, after it has stayed declared for its settle window of 5 seconds. `key=("case_id",)` says which business object the effect acts on, so one ticket gets one acknowledgement however many times the body runs. [Effects](concepts/effects.md) explains each parameter.
- `Endpoint(...)` lists everything the engine needs to know, and `code_version` names this version of the code.

[How it works](concepts/how-it-works.md) explains why the body runs more than once and why that is safe.

## A model for development

The runtime calls models, not your endpoint. For development, give it a deterministic fake. `support/fake.py`:

```python
from mz_agents.runtime.models import FakeModel, prompt_text


def answer(request):
    text = prompt_text(request).lower()
    if "cracked" in text or "broken" in text:
        return {"kind": "damaged"}
    if "never arrived" in text:
        return {"kind": "not_received"}
    return {"kind": "other"}


backend = FakeModel(answer)
```

To use Claude instead, set `ANTHROPIC_API_KEY` and pass `--claude default` in place of `--model ...` below.

## Run it

```
uv run mz-agents dev support.app:ENDPOINT --model 'default@fake-1=support.fake:backend'
```

`mz-agents dev` deploys the engine into the schema `agents`, serves your endpoint on a free local port, and runs the runtime against it, all in one process. It prints one line when it is ready:

```
serving ['acknowledge'] at http://127.0.0.1:53817, engine in schema agents of postgresql://...
```

The `--model` flag registers the fake under the alias `default` at version `fake-1`. The version is part of every recorded model answer, so change it whenever the backend's answers would change.

## Open a ticket and watch the case

In a second terminal, with the same `MZ_URL`, insert a ticket:

```
psql "$MZ_URL" -c "INSERT INTO support.open_tickets VALUES ('case-1', 'o-1', 'cust-1', 'The lid arrived cracked')"
```

Once the acknowledgement's 5 second settle window has passed, the first terminal prints it:

```
to cust-1: We got your message about a damaged order.
```

Ask the engine how the case ended:

```
psql "$MZ_URL" -c "SELECT workflow, case_id, status, output FROM agents.case_results"
```

```
  workflow   | case_id | status |  output
-------------+---------+--------+-----------
 acknowledge | case-1  | done   | "damaged"
```

And see the effect it committed:

```
psql "$MZ_URL" -c "SELECT action, key, state FROM agents.effect_state"
```

The `support.ack` effect is `confirmed`.

To see what a case is waiting for while it runs, ask `why`:

```
uv run mz-agents why acknowledge case-1
```

Insert another ticket and run `why` at once. It reports that the case waits on the acknowledgement at the gate, inside its settle window. [Operations](operations/index.md) describes `why` and the other commands.

Stop the process with Ctrl-C. Nothing is lost: every case, answer and effect is in the database, and the next `mz-agents dev` picks up where this one stopped. To start over, `uv run mz-agents reset --yes` drops the engine schema and all its state. It leaves your own tables alone.

## Write the first test

You can test a workflow without Materialize. `run_step` runs a body once, in memory, exactly as the endpoint would, with rows and answers you supply. It returns a `StepRun` with the run's `status` (`"done"`, `"pending"` or `"failed"`), its `output`, the `effects` it declared, and the `requests` nothing answered.

`tests/test_app.py`:

```python
from mz_agents.testing import run_step
from support.app import Category, Ticket, send_ack, wf

TICKET = Ticket(order_id="o-1", customer_id="cust-1", body="The lid arrived cracked")


def test_declares_one_acknowledgement() -> None:
    run = run_step(wf, TICKET, answers={"Classify": Category(kind="damaged")})
    assert run.status == "pending"  # it waits for the acknowledgement's outcome
    [ack] = run.effects_of(send_ack)
    assert ack.body == "We got your message about a damaged order."


def test_returns_the_category() -> None:
    run = run_step(wf, TICKET, answers={"Classify": Category(kind="damaged"), send_ack: None})
    assert run.status == "done" and run.output == "damaged"
```

`answers` maps what the body waits on to its answer. A string key answers any model call whose prompt contains it. An action answers an awaited effect of that action with the action's result.

```
uv run pytest
```

`mz_agents.testing` has two more tools. `check_stable` checks that an effect, once it happens, does not change what the body declares. `Simulation` runs the real engine and runtime against a scratch database on a compressed clock, for tests of timing and interleavings. The [tutorial](tutorial.md#stage-7-test-the-chargeback-interleaving) writes a `Simulation` test, and [Programming](programming/index.md) covers all three.

## Next

- The [tutorial](tutorial.md) builds a refund workflow that waits for people, issues refunds, and reverses them when a chargeback arrives.
- [How it works](concepts/how-it-works.md) explains the model behind what you just ran.
