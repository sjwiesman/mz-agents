# Examples

Each example is an SDK endpoint (`app.py`) and a demo (`demo.py`). A demo
creates a scratch database with the example's tables, deploys the engine from the
app's manifest, runs the runtime against the app in-process, and plays scenarios.
It narrates what happens and asserts it as it goes. Models are deterministic fakes
that read their prompts. The demos double as tests (`tests/examples`).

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
| `refunds` | The support agent from the design: three steps (`triage`, `resolve`, `reply`), a tool called in parallel with a model, approvals withdrawn by a chargeback, a fraud-review child shared by one customer's tickets with salted best-of-three votes, reships. |
| `rebooking` | A long-running decision under a moving world: a slipped sailing, space taken mid-approval, re-deciding with fewer options, rebooking, and a recovered ETA that withdraws everything. The run history matches the logistics write-up's r1 to r7. |
| `assistant` | An agent loop: a chat assistant whose user messages are events. A new message re-derives the whole conversation, but earlier turns replay from the ledger, so each message costs only its own model calls, and each reply is sent once. |

To run an example as real processes instead (the endpoint and the runtime as two
processes talking HTTP), create its tables, serve it, and run the runtime with
the demo's fake model:

```
export MZ_URL=postgresql://materialize@localhost:16875/materialize
uv run python -m examples.setup refunds
uv run mz-agents serve examples.refunds.app:ENDPOINT --port 8765 &
uv run mz-agents run --endpoint http://127.0.0.1:8765 \
    --model 'default@fake-1=examples.refunds.fake:backend' --deploy
```

For development, `mz-agents dev` does the same in one process: it deploys the
engine, serves the endpoint on a free port, runs the runtime against it, and
prints the endpoint URL. The endpoint and the runtime still talk over HTTP.

```
uv run mz-agents dev examples.refunds.app:ENDPOINT --model 'default@fake-1=examples.refunds.fake:backend'
```

Then add a ticket from any SQL client and watch it resolve:

```sql
INSERT INTO support.orders VALUES ('o-9', 9000, NULL);
INSERT INTO payments.payment_state VALUES ('o-9', 0, false);
INSERT INTO support.open_tickets VALUES ('case-9', 'o-9', 'cust-1', 'email', 'Cracked lid, refund $40');
SELECT * FROM agents.case_results;
```

To use Claude instead of the fake model, replace `--model ...` with
`--claude default` and set `ANTHROPIC_API_KEY`. The examples' prompts were
written for the fake models, so expect different decisions.
