# Examples

Each example is an SDK endpoint (`app.py`) and a demo (`demo.py`). A demo
creates a scratch database with the example's tables, deploys the engine from the
app's manifest, runs the runtime against the app in-process, and plays scenarios.
It narrates what happens and asserts it as it goes. Each app asks its model
through tools (`@tool`) whose bodies are deterministic stand-ins that read their
prompts, so no example needs credentials. The demos double as tests (`tests/examples`).

Start Materialize, then run a demo from the repository root:

```
docker run -d --name mz-agents-dev -p 16875:6875 materialize/materialized:v26.47.0
uv run python -m examples.refunds.demo
uv run python -m examples.rebooking.demo
uv run python -m examples.assistant.demo --keep   # keep the database to inspect it
```

Set `MZ_URL` to use another Materialize. The default is
`postgresql://materialize@localhost:16875/materialize`.

| Example | Shows |
|---|---|
| `refunds` | The support agent from the design: one body with two steps (`triage`, `choose`), a carrier tool called in parallel with a model tool, an approval withdrawn by a chargeback, a fraud-review child shared by one customer's tickets with best-of-three votes told apart by an extra tool argument, reships. |
| `rebooking` | A long-running decision under a moving world: a slipped sailing, space taken mid-approval, re-deciding with fewer options, rebooking, and a recovered ETA that withdraws everything. |
| `assistant` | An agent loop: a chat assistant whose user messages are events, one `ctx.each` iteration per message. An iteration is fixed once it ends, so each message costs only its own model turns, and each reply is sent once. The conversation stays open until the user says goodbye. |

To run an example as real processes instead (the endpoint and the runtime as two
processes talking HTTP), create its tables, serve it, and run the runtime:

```
export MZ_URL=postgresql://materialize@localhost:16875/materialize
uv run python -m examples.setup refunds
uv run mz-agents serve examples.refunds.app:ENDPOINT --port 8765 &
uv run mz-agents run --endpoint http://127.0.0.1:8765 --deploy
```

For development, `mz-agents dev` does the same in one process: it deploys the
engine, serves the endpoint on a free port, runs the runtime against it, and
prints the endpoint URL. The endpoint and the runtime still talk over HTTP.

```
uv run mz-agents dev examples.refunds.app:ENDPOINT
```

Then add a ticket from any SQL client and watch it resolve:

```sql
INSERT INTO support.orders VALUES ('o-9', 9000, NULL);
INSERT INTO payments.payment_state VALUES ('o-9', 0, false);
INSERT INTO support.open_tickets VALUES ('case-9', 'o-9', 'cust-1', 'email', 'Cracked lid, refund $40');
SELECT * FROM agents.case_results;
```

To ask a real model, replace a model tool's body with a call to it, for example
through the Anthropic Python SDK, bump the tool's `version`, and set the model's
credentials, such as `ANTHROPIC_API_KEY`, where the endpoint runs. The examples'
prompts were written for the stand-ins, so expect different decisions. See
[Tools](../docs/guide/programming/tools.md#call-a-model).

## Testing without the engine

`run_step` and `check_stable` (from `mz_agents.testing`) run workflow code in
memory, exactly as the endpoint runs it, with no Materialize. Rows come from a
mapping of views to rows, and tools (a model's among them), approvals and
awaited effects from `answers`, by their name or object. Steps, iterations and children run in memory too.

```python
from examples.refunds.app import Evidence, Intent, Payment, Policy, Remedy, choose, decide, payments, policy
from mz_agents.testing import run_step

ev = Evidence(
    order_id="o-1", customer_id="cust-1", total_cents=60000, intent=Intent(kind="damaged", claims=[]), tracking=None
)
run = run_step(
    choose,
    ev,
    rows={
        payments: {"o-1": Payment(open_chargeback=False)},
        policy: Policy(auto_limit_cents=20000, fraud_review_over_cents=100000),
    },
    answers={decide: Remedy(kind="refund", amount_cents=50000, rationale="damaged")},
)
assert run.status == "pending"  # it waits for a person
assert [r.name for r in run.requests] == ["refund"]
```

Pass a whole workflow to run its body on one input: `run_step(wf, ticket, ...)`.
The run reports `status`, `output`, `effects` (with decoded args), the
`requests` nothing answered, and the keys it `reads`.

`check_stable` checks the rule a body must keep: an effect that happens must not
change what the body declares. It runs the body, lets every declared effect
happen through `apply` (which changes the in-memory world as the action would),
runs again, and fails naming the first declaration that went away and the reads
that changed. A decision that reads a field its own effect changes belongs in a
step, which is fixed once it returns.

```python
from mz_agents.testing import check_stable


def refunded(world, r):
    world.table(payments).update(r.order_id, refunded_cents=r.amount_cents)


check_stable(
    wf,
    ticket,
    world={orders: {...}, payments: {...}, policy: ...},
    answers={classify: ..., decide: ..., "refund": "approved", write_reply: "..."},
    apply={refund: refunded},
)
```

`tests/examples/test_stable.py` runs it on every example. It also shows a real
instability: the rebooking body offers only sailings with free space, so when
its own rebooking takes the last slot, the next run no longer offers that
sailing and withdraws the rebooking it already made.

## Asking why a case waits

`mz-agents why <workflow> <case>` (or `print(client.case(wf, case).describe())`)
says where a case stands and what it waits for, including the steps,
iterations and children under it, so you need not know their case IDs. With
the refunds endpoint running under `mz-agents dev`, a $500 refund waits for a
person inside the `choose` step:

```
$ uv run mz-agents why --url $MZ_URL order_exception case-7
order_exception/case-7: waiting, run 2 on refunds-1 (read result:case:order_exception.triage/case-7%2Ftriage%2F3b598f0f083534c1)
  waits on step choose (order_exception.choose/case-7/choose/e2a09a7d8c9444b7)
  asks a person: refund
  order_exception.choose/case-7/choose/e2a09a7d8c9444b7: waiting, run 2 on refunds-1 (read result:9da2e5c337cc8d860d424d9919d1ba6e)
    waits on approval 'refund' in queue refunds, until 2026-11-10T22:39:42+00:00
  finished under it: 1
```

It also shows effects held at the gate or held by a run that waits, the undos
running for a cancelled case, a case kept open by `ctx.keep_open` and the timer
that ends it, and steps an undo voided. `CaseHandle.describe()` returns the same
as a `CaseDescription`.

## Exporting an audit trail

`mz-agents export --since <time>` writes the runs, intents, outbox rows and
seals stamped at or after `<time>` as JSON lines, from the engine's tables and
from the archive tables that maintenance moves finished cases to. `<time>` is
epoch milliseconds or an ISO 8601 time, UTC when it names no zone:

```
$ uv run mz-agents export --url $MZ_URL --since 2026-11-01 --out audit.jsonl
exported 5120 rows
$ head -1 audit.jsonl
{"table":"runs","archived_at":1762981200000,"row":{"run_id":"5f29...","workflow":"order_exception",...}}
```

`archived_at` is null for a row maintenance has not moved. A row is written
once even when two maintenance passes both archived it. Calls, approvals,
logs and events are deleted after the retention period, not archived, so the
export does not hold them, and a finished case keeps only the effects,
children and steps of its latest run, not its reads.
