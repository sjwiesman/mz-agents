# Five layers for agents that act

December 21, 2026 · Research prototype · [Design questions](../../docs/plans/2026-12-20-responsibilities.md) · [Earlier experiments](../responsibilities/README.md)

**New to the harness?** [Build a notification agent and a release investigator](../../docs/building-agents.md) with two step-by-step Python examples.

**Give the model a question. Give the workflow a responsibility. Give the resource owner the final say.** An incident and a release can each have a good reason to ask for Jo. If the incident can also use Sam, the staffing desk can handle both. The incident investigator should never need to know about the release.

The [core](planning.py) uses normal Python functions and values. Each layer can be used on its own. The same policies run in a plain Python test and in a Materialize workflow. No installed SDK or engine changes are required.

| Layer | What an author writes | What comes out |
| --- | --- | --- |
| Judgment | `await judge(question)` | One typed answer. The caller controls which facts are disclosed. |
| Investigation | `await investigate(initial, advance, limit=3)` | A result or `Exhausted(last_state)`. A step can ask another specialist. |
| Responsibility | A function of current inputs and observed outcomes | `Plan(status, proposals)`. A waiting or satisfied case can have no proposals. |
| Admission | `admit(proposals, guards=…, quote=…, limits=…, select=…)` | A feasible selection and a reason for each skipped alternative. |
| Settlement | For a live target use `ctx.maintain`. For one-way actions in this lab use `ledger.issue` and `ledger.settle`. | An updated or withdrawn target, or a history of pending and resolved attempts. |

## Try it

From the repository root, these runs use the checked-in recordings. They need Python 3.13 or later. No database, API key or paid request is required.

```sh
uv run --isolated --locked python -m research.harness.demo
uv run --isolated --locked python -m research.harness.lead
uv run --isolated --locked python -m research.harness.warehouse
uv run --isolated --locked pytest -q research/harness
```

### Start with two competing proposals

This complete example runs in a Python session with the project installed. Swap `best` for `greedy` without changing either plan.

```python
from research.harness import Claim, Plan, Proposal, Terms, admit, best, greedy

incident = Plan(
    "customers blocked",
    (
        Proposal("checkout", "Jo"),
        Proposal("checkout", "Sam"),
    ),
)
release = Plan("ready for review", (Proposal("release", "Jo"),))


def quote(p):
    value = {"checkout": 100, "release": 60}[p.key]
    return Terms(value - int(p.target == "Sam"), (Claim(p.target),))


decision = admit(
    (*incident.proposals, *release.proposals),
    quote=quote,
    limits={"Jo": 1, "Sam": 1},
    select=best,
)
assert {b.proposal.key: b.proposal.target for b in decision.accepted} == {
    "checkout": "Sam",
    "release": "Jo",
}
```

The two incident proposals share a key, so at most one can win. Two different keys may win together. A command requiring both a seat and cash would have two claims in one `Terms`. Both must fit. Missing capacity is zero. Repeated claims add up.

[Admission](admission.py) runs the application's guards before quoting a proposal. A guard returns a reason or `None`. The host determines value and claims. Even if an advisor selects the winners, admission checks membership, exclusivity and total demand independently. The [tests](test_operations.py) try a fabricated price, two winners for one operation and two calls on one resource. An invalid selection raises an error before any attempt is issued.

| Choice | Incident | Release | Total value |
| --- | --- | --- | ---: |
| Greedy by value | Jo | Waiting | 100 |
| Best feasible combination | Sam | Jo | 159 |

`best` enumerates alternatives, including doing nothing. It refuses searches above 100,000 combinations. `greedy` is a stable, positive-value baseline. Both are serial research implementations. Neither optimizes fairness over time. An application with a different objective can pass its own selector. Skipped reasons describe the selected portfolio, not a proof of optimality.

## How the plans arise

The [on-call desk](oncall.py) needs two evidence items per job. The incident specialist checks external impact and failed orders. The release specialist checks compatibility and canary health. This is the offline path for one incident.

```python
import asyncio
from research.agents.model import Tape
from research.harness.oncall import DUTIES, RULES, assess, recommend, recorded, signals


async def incident_plan():
    task = DUTIES["checkout"]
    evidence = signals("page")
    finding = await assess(RULES[task.kind], evidence.__getitem__, recorded(Tape()))
    return recommend(task, finding)


plan = asyncio.run(incident_plan())
assert plan.status.verdict == "ready"
assert [p.target.engineer for p in plan.proposals] == ["Jo", "Sam"]
```

**Judgment.** `Judgment[Question, Verdict]` is an async callable. In a test, pass a function returning a chosen verdict. In a workflow, pass a function that awaits `ctx.observe`. The recorded provider sees a rule and one piece of untrusted text. It never receives the roster, approval or priority. The application owns projection, schema validation and failure policy.

**Investigation.** Each step reads one signal. Only a positive result advances to the next gate. Missing evidence, an ambiguous interpretation and a spent step budget give different findings. The step returns `Continue[tuple[int, ...]]` with the evidence revisions so far or `Stop[Finding]`. The state and result can differ. The [loop](planning.py) runs ordinary async Python inside a helper. It bounds logical steps per invocation. Nested calls need their own limits. Provider usage limits, shared cost and reusable per-step checkpoints are separate concerns.

**Responsibility.** A duty stays open when a specialist stops. The function `recommend` turns its finding into a visible status and zero or more proposed assignments. The caller supplies its lifetime. In the SDK, the duty row is the identity and tracked reads drive re-evaluation. In the travel simulator, an explicit tick passes the current trip and a read-only history. There is no additional scheduler or agent base class.

### One investigation can delegate another

“Review the release. If it fails, check whether customers are affected.” The [lead](lead.py) can invoke either specialist using the same `Judgment` call shape. Each child runs its own bounded investigation and returns a plan. The next model turn sees only the instruction and the children's verdicts. The host retains the proposals. A partial, repeated, out-of-scope or escalated investigation exposes no work to the staffing desk.

The same loop accepts a model deciding each next step, or a small rule such as `Route(first="release", then_on="blocked")`. In the guarded versions an independent operator rule checks the next delegation **before** the child reads its evidence. Approval to assign a qualified engineer is a separate check.

| Coordinator | Exact paths and stopping decisions / 8 | Coordinator questions | Specialist questions |
| --- | ---: | ---: | ---: |
| Model picks each step, no delegation guard | 1 | 18 | 17 |
| Same model, operator checks each step | 1 | 17 | 15 |
| Model translates each distinct instruction once, operator checks each step | 8 | 4 | 17 |
| Operator rule alone | 8 | 0 | 17 |

The unguarded run is a negative control. It requested an already consulted child five times. On a healthy release it also consulted the incident specialist and proposed two individually permissible assignments. The instruction called for only the release review. Checking scope prevented the extra read but could not make a bad choice productive.

**Implementation choice.** If the rule is known, just pass its `choose` method. When instructions arrive as text, a bounded rule gives the operator both branches to inspect. An open-ended controller is still useful when the possible paths cannot be listed ahead of time. The experiment does not establish how to authorize an unseen path. The operator grants here already encode the intended policy, so they also give us a strong deterministic baseline.

The study uses four authored instructions across eight synthetic cases, with repeated prompts sharing answers. Exact match scores the ordered child calls and terminal state. The assignment tests are separate. We added the translation arm after seeing the step failures. The [recording](lead.json) holds 14 distinct director replies and four translations from `gpt-5.4-mini-2026-03-17`, totaling 3,226 input and 258 output tokens. Specialist questions reuse [previous recordings](../agents/labels.json). These small examples test composition and failure behavior. They cannot rank general agent capability.

## Two ways to settle

### Keep a shared board current

The [installed example](installed.py) registers a judgment as an observable, the investigation as a read-only helper and one responsibility per duty. A separate workflow reads current plans, approvals and staffing. It alone can change a simulated board. One update replaces the whole roster so moving Jo between jobs never requires two independently visible writes.

With the [vendored DDIR server](../../vendor/README.md) built and a local Materialize on port 16875, run the following in the repository root. Alternatively point `MZ_URL` at a scratch instance. The demo creates and drops its own disposable database.

```sh
uv run --isolated --locked python -m research.harness.installed
```

| Change | Incident | Release | Cumulative recorded model calls |
| --- | --- | --- | ---: |
| Both duties approved | Sam | Jo | 4 |
| Sam goes off duty | Jo | — | 4 |
| Sam returns | Sam | Jo | 4 |
| Incident evidence reissued with identical text at revision 2 | — | Jo | 4 |
| Approval covers the new evidence | Sam | Jo | 4 |
| New evidence says only internal tenants are affected | — | Jo | 5 |
| Release approval withdrawn | — | — | 5 |

The measured run created the board once, replaced it five times and withdrew it once. The model question includes only meaning-bearing text. The approval includes the task revision and every evidence revision. An identical answer can therefore be reused while the earlier approval expires. This example assumes authoritative revisions and one roster per contention domain. Independent boards sharing engineers would require shared admission.

### Keep an outstanding purchase accountable

The [travel manager](travel.py) needs no investigation loop. One judgment interprets the request. The application checks the result against exact approved terms and live offers at dispatch. Reissuing an old plan after permission changes cannot bypass that check. The [walkthrough](demo.py) uses one ledger per trip.

| Event | Operation | Consequence |
| --- | --- | --- |
| Morning flight costs 195 | `book/0`, attempt 1 | Provider refuses. The money is available again. |
| Evening flight costs 360 | `book/0`, attempt 2 | Permission disappears while the reply is missing. The booking stays pending. |
| Ticket arrives late | Same attempt | The goal remains open. Watch the ticket. |
| Carrier cancels | `refund/0`, attempt 3 | A separate standing permission permits recovery. Only a confirmed refund restores 360. |
| Traveler approves a new fare of 390 | `book/1`, attempt 4 | A new purchase fits the original 420 budget. Arrival satisfies the goal. |

The [ledger](settlement.py) reserves every selected claim together at issue. The planner receives an immutable history snapshot. An unanswered attempt keeps its claims and excludes alternatives. A definitive refusal releases them and suppresses that exact rejected proposal. A confirmed receipt consumes the allowance. A duplicate reply is harmless, a conflicting reply is rejected and a response to an older attempt cannot settle its replacement. The application decides when a refund creates new capacity and when a genuinely new operation is warranted.

The ledger models a synchronous dispatch boundary with one writer and trusted, non-reentrant callbacks. It uses gross limits, immutable targets and attempt numbers local to one ledger. Issuing stands in for sending. An adapter with a queue between selection and send would need a fresh check at the actual dispatch boundary. There is no persistence or crash recovery in this prototype.

## A third application with no model

[Warehouse orders](warehouse.py) reuse the same `Ledger.issue` and `Terms`. One item is moving from east to west. We cannot yet guarantee pickup at either depot. We can offer one delivery if its origin can be chosen after the transfer settles. Every order claims total stock. A pickup additionally claims stock at a specific depot.

The earlier [inventory calculation](../responsibilities/inventory.py) supplies conservative limits. The generic harness matched the specialized implementation for each of 100 suppliers. It accepted 3,710 of 5,000 orders before transfer receipts arrived and 146 more after they arrived, even though customer confirmations were still missing. Replaying the queue after confirmation issued nothing. This depends on atomic transfers and the ability to defer routing. A partial debit without a matching credit would change the calculation.

## What belongs in the SDK?

1. **Keep the typed call shape.** A single answer, delegated investigation and deterministic policy should be interchangeable where their input and output types agree. Keep provider registration, scope and cost explicit at the boundary.
2. **Let a loop stop with a different type.** The prototype works with the existing `Continue` and `Stop` values. The installed range protocol currently serializes both as state. Native incremental execution of this API needs separate result encoding. The current example replays the helper using tracked observations.
3. **Make proposals readable.** A current plan is useful to an operator, a parent and an admission policy. Preserve both the reason for waiting and why each option was skipped. Separate permission to consult a child from permission to act on its output.
4. **Choose the resource owner explicitly.** Keep a replaceable policy for a small contested set. For concurrent admission across many owners, the engine needs to enforce the joint claim against a common snapshot. A Python selector alone cannot provide that guarantee.
5. **Keep reversible targets and irreversible operations distinct.** The same selection can feed a maintained board or issue a command. Withdrawing the first removes it. Withdrawing a goal cannot erase a charge or make a missing reply mean refusal.

To collect a separate paid coordinator recording, use a new file and the existing `OPENAI_API_KEY` or `OPEN_AI` environment setup. Only synthetic coordinator prompts are sent. This optional command allows up to 28 distinct prompts with provider retries disabled.

```sh
uv run --isolated --locked --extra openai --env-file .env python -m research.harness.lead --live --tape /tmp/harness-director.json
```
