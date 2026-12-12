# Client

This page is the reference for `Client`, the application-side connection to a deployed engine, and the types it returns. Applications use it to start cases, send events, answer approvals and read results. Operators use it to stop cases, pause the gate, resolve conflicts and roll out code. Step-by-step operator procedures and the matching CLI commands are in [Operations](../operations/index.md).

Every `Client` call is plain SQL against the engine schema, so any SQL client can do the same. Every write is visible to the runtime as soon as Materialize ingests it, and no call waits for a workflow to react, except `CaseHandle.result`.

```python
from datetime import timedelta
from mz_workflows.client import Client

with Client("postgresql://materialize@localhost:6875/materialize") as client:
    conv = client.start("assistant", "conv-1", {"customer_id": "cust-1"})
    conv.send("message", {"text": "Where is my order?"})
    for req in client.approvals("refunds"):
        client.respond(req, "approved", approver="ann", shown=req.show)
    print(conv.result(timedelta(seconds=30)))
```

## `Client`

```python
class Client:
    def __init__(self, url: str, schema: str = "agents") -> None
```

A connection to a deployed engine. `url` is a Materialize connection URL. `schema` is the engine schema the runtime deployed. Use it as a context manager, or call `close()`.

### Cases

#### `Client.start`

```python
def start(self, workflow: Workflow | str, case_id: str, input: Any = None) -> CaseHandle
```

Starts the case `case_id` of a workflow whose cases come from code, one declared without `cases=`, and returns its handle. `input` is any JSON-able value, or `None` for no input. To start a case of a workflow with a case relation, insert a row into that relation, and use `case` for its handle. **Raises** `ValueError` for an empty `case_id`.

```python
handle = client.start("fraud_review", "cust-1", {"customer_id": "cust-1"})
```

#### `Client.case`

```python
def case(self, workflow: Workflow | str, case_id: str) -> CaseHandle
```

The handle of a case, however it was started. Making a handle writes nothing. **Raises** `ValueError` for an empty `case_id`.

#### `Client.send`

```python
def send(self, workflow: Workflow | str, case_id: str, name: str, payload: Any = None) -> None
```

Sends an event named `name` to a case. `payload` is any JSON-able value. It returns once the event is stored. The runtime then publishes it at the end of the case's events of that name, and from then on bodies read it with `ctx.events(name)`, and a body that reads events of that name re-runs. `ctx.signal(name)` waits for the first one. Events one client sends are published in the order it sent them.

#### `Client.stop`

```python
def stop(self, workflow: Workflow | str, key: str) -> None
```

Stops a case, however it was started: it ends as if its row left the cases view. For a workflow with a case relation, `key` is the row key and the row's newest stay is stopped. A case that already ended with `ctx.end` is not changed.

Its effects not yet sent are withdrawn. Every effect it maintains that is not committed, its unfinished children's included, is undone, newest confirmed first, once it is confirmed. What it committed stays. The case never runs again. For a row of a case relation, a new case starts once the row leaves and comes back.

Also `mz-workflows stop <workflow> <key>`.

```python
client.stop("entitlement", "sub-42")
```

#### `Client.result`

```python
def result(self, workflow: Workflow | str, case_id: str) -> CaseResult | None
```

How the case ended (see [`CaseResult`](#caseresult)), or `None` while it has neither ended with `ctx.end` nor failed. A case ends when the runtime seals it, shortly after its body returns `ctx.end(value)` and only if that run's reads still hold. For a workflow with a case relation, `case_id` is the row key, and the row's newest stay is read. `outcome` reads a live case's current outcome.

#### `Client.outcome`

```python
def outcome(self, workflow: Workflow | str, key: str) -> Any
```

The case's current outcome: what its newest done run that still holds returned, or the value it ended with. `None` before a run is done. For a workflow with a case relation, `key` is the row key, and the row's newest stay is read.

```python
tier = client.outcome("loyalty_tier", "cust-1")
```

#### `Client.stays`

```python
def stays(self, workflow: Workflow | str, key: str) -> list[str]
```

The case IDs of every stay of the row `key` of a workflow's case relation, oldest first: `key`, then `key~1`, `key~2`, ... Empty for a row that never entered it.

```python
assert client.stays("low_stock", "sku-9") == ["sku-9", "sku-9~1"]
```

#### `Client.describe`

```python
def describe(self, workflow: Workflow | str, case_id: str) -> CaseDescription
```

Describes a case (see [`CaseDescription`](#casedescription)), from one consistent read of the engine. `print()` it for the text `mz-workflows why` shows. Also `CaseHandle.describe` and `mz-workflows why <workflow> <case>`. **Raises** `ValueError` for an empty `case_id`.

### Approvals

#### `Client.approvals`

```python
def approvals(self, queue: str | None = None) -> list[ApprovalRequest]
```

The open approval requests, of every queue or of `queue`, in no particular order. A request leaves the list once answered, when its body stops asking for it, or when its case finishes.

#### `Client.respond`

```python
def respond(
    self,
    approval: ApprovalRequest | str,
    outcome: Literal["approved", "rejected", "edited"],
    *,
    approver: str,
    note: str | None = None,
    edited: Any = None,
    shown: Any = None,
) -> None
```

Answers an approval request, given as an `ApprovalRequest` or its fingerprint. With `"edited"`, pass the replacement for `show` as `edited`. The body receives it as `Decision.edited`. `approver` names who answered. `note` is free text. `shown` is what the reviewer was actually shown, recorded for audit. A later answer to a request that is still asked replaces an earlier one, and the body runs again with it. A request is asked while a live run of its case, settled and not rolled back, still names it and it has not timed out: the engine's `asked_approvals` view, of which `approvals` is the unanswered part. **Raises** `ValueError` for another `outcome`, and `ApprovalClosedError`, recording nothing, for a request that is no longer asked: its material changed, its case moved on or ended, or it timed out. The check reads `asked_approvals` before the insert, because Materialize runs no write statement over a view with a temporal filter. An answer that lands between the two changes nothing, since no run reads its request any more.

### Holds

#### `Client.held_by_wait`

```python
def held_by_wait(self, workflow: Workflow | str | None = None) -> list[HeldByWait]
```

The confirmed effects each case holds only because its latest run waits, of every workflow or of `workflow`, as [`HeldByWait`](#heldbywait): its newest done run declared them, the waiting run does not, and none is undone or updated until the run completes.

### Notices

#### `Client.notices`

```python
def notices(self, workflow: Workflow | str | None = None) -> list[Notice]
```

Every commit a live run declares again with other args than it was sent with, of every workflow or of `workflow`, as [`Notice`](#notice). Nothing is sent for those args: a commit is never sent again. `mz-workflows why` shows the notices of a case.

### The gate

#### `Client.pause`

```python
def pause(self, *, workflow: Workflow | str | None = None, action: str = "*") -> None
```

Holds matching effects at the gate until `resume`. `workflow=None` matches every workflow, and `action="*"` every action. A pause of a workflow also holds the undos of the effects its cases declared, matched by the undo action or the undone effect's action, so a workflow paused before its rows leave undoes nothing until `resume`. Effects already admitted are not affected, and bodies keep running.

#### `Client.resume`

```python
def resume(self, *, workflow: Workflow | str | None = None, action: str = "*") -> None
```

Lifts a pause. Pass the same `workflow` and `action` as the `pause`: only an exact match is removed.

#### `Client.resolve_conflict`

```python
def resolve_conflict(self, action: str, key: str, effect_id: str, *, resolver: str) -> None
```

Settles a conflict: effects of one action under one business key with different args, which the gate holds until a person chooses. `effect_id` becomes the one version of (`action`, `key`) the gate may admit, and `resolver` names who chose. `key` is the effect's key text, as the engine's `conflicts` view shows it. Once a key has a resolution, only resolved versions of it are admitted. It checks nothing about the key's holder yet: see [Not yet in the engine](../operations/architecture.md#not-yet-in-the-engine).

### Unknown effects

#### `Client.unknown_effects`

```python
def unknown_effects(self) -> list[UnknownEffect]
```

Every effect in state `unknown`, decided or not, oldest first, as [`UnknownEffect`](#unknowneffect). The ones that need an operator have `decision` None.

#### `Client.decide`

```python
def decide(
    self,
    effect_id: str,
    choice: Literal["done", "reissue", "abandon"],
    *,
    by: str,
    result: Any = None,
    note: str | None = None,
) -> None
```

Records an operator's decision on an `unknown` effect, which a body that awaits the effect applies: `"done"` (the write is at the target, and `result` is what the action would have returned), `"reissue"` (send it again under its next issue, a new effect ID and idempotency key, which the `unknown` effect yields its business key to) or `"abandon"` (give it up: the await raises `EffectAbandonedError`). The effect stays `unknown` whatever the choice, and is never undone. `by` names who decided, and `note` is free text for the audit trail.

A decision is written once, only while the effect is `unknown`, and is never changed. The check and the insert are one statement, so two operators deciding at once cannot both win. Raises `ValueError`, writing nothing, for another `choice`, a `result` with a choice other than `"done"`, an effect that is not `unknown`, or one that already has a decision. See [Unknown effects](../operations/unknown-effects.md).

### Code versions

#### `Client.rollout`

```python
def rollout(
    self,
    workflow: Workflow | str,
    to: str,
    *,
    plan: bool = False,
    canary_percent: int = 0,
    drain: bool = False,
    force: bool = False,
    app: str | App | None = None,
) -> RolloutPlan | None
```

Moves the open cases of `workflow` to code version `to`, which re-runs each moved case, and the steps and iterations under it, on that version.

| Parameter | Meaning |
|---|---|
| `to` | The target code version |
| `plan` | Return a `RolloutPlan` of what moving the cases would change, and write nothing |
| `canary_percent` | Move only this percent of cases, picked by case ID. The rest keep the current version |
| `drain` | Cases that have already run keep the version they ran |
| `force` | Skip the plan and apply. Returns `None` |
| `app` | The code of `to`: its `App`, or where to import it from as `"module:attr"`. A plan runs its bodies in this process, and it must be the build deployed as `to`. A rollout that moves no case needs none |

Without `plan` or `force`, it plans first and raises `RolloutRefused`, writing nothing, when the new code would undo an effect already confirmed. It raises `ValueError` when `app` does not serve `workflow` at `to` or is not the build deployed as `to`. Otherwise it writes the rollout row and returns the plan. Steps and iterations run in their case's runs, so on its version. `undo:` and `hold:` cases run the live version of the workflow they act for. Also `mz-workflows rollout plan` and `mz-workflows rollout apply`.

```python
print(client.rollout("order_exception", "refunds-4", plan=True, app="app_v4:APP"))
```

### Lifecycle

| Method | Meaning |
|---|---|
| `close()` | Closes the connection |
| `__enter__()`, `__exit__()` | Context manager that closes on exit |

## `CaseHandle`

```python
@dataclass(frozen=True)
class CaseHandle:
    workflow: str
    case_id: str

    def result(self, timeout: timedelta | None = None) -> CaseResult
    def send(self, name: str, payload: Any = None) -> None
    def stop(self) -> None
    def describe(self) -> CaseDescription
```

A name for one case, from `Client.start`, `Client.case` or `Simulation.start`. Making one writes nothing, and a handle for a case that does not exist waits until it does.

- **`result(timeout=None)`** waits until the case has a result and returns it, or raises `TimeoutError` after `timeout` of real time. `None` waits for as long as it takes. A `"failed"` result is returned as soon as the case's latest run fails, and is not final. Under a Simulation the timeout is not scaled, and the Simulation settles while it waits.
- **`send`**, **`stop`**, **`describe`** are `Client.send`, `Client.stop` and `Client.describe` for this case.

## `CaseResult`

```python
@dataclass(frozen=True)
class CaseResult:
    status: Literal["done", "failed"]
    output: Any = None
    error: Any = None
```

A case's result, from `Client.result` or `Simulation.result`. `"done"`: the case ended with `ctx.end(value)`, and `output` is `value` as JSON. `"failed"`: the case's latest run raised, and `error` describes it. A failed case is not final: it runs again when anything that run read changes.

## `CaseDescription`

```python
@dataclass(frozen=True)
class CaseDescription:
    workflow: str
    case_id: str
    status: CaseStatus
    sealed: bool
    latest_run: RunSummary | None
    waiting_on: list[str]
    held_effects: list[tuple[str, str, str]]
    pending_requests: list[str]
    last_rerun_reason: str
    due: str | None = None
    output: Any = None
    error: str | None = None
    notes: dict[str, str] = {}
    undos: list[tuple[str, str, str]] = []
    voided: list[str] = []
    notices: list[tuple[str, str, str]] = []
    sleeps_until: int | None = None
    accepted: bool = False
    holds_because: str | None = None
    children: list[CaseDescription] = []
    finished_children: int = 0

CaseStatus = Literal["absent", "new", "waiting", "live", "open", "sealing", "done", "ended", "failed", "stopped"]
```

Where a case stands and what it waits for. `str()` renders it as `mz-workflows why` prints it.

| `status` | Meaning |
|---|---|
| `"absent"` | No case of this ID exists, and none ever ran |
| `"new"` | The case exists and has not run yet |
| `"waiting"` | Its newest run waits, on `waiting_on` |
| `"live"` | Its newest run returned without ending the case. `output` is its current outcome, and it re-runs when something it read changes |
| `"open"` | A step or iteration, listed under `children`, that its case's newest run is inside and that has not ended |
| `"sealing"` | Its newest run returned `ctx.end(value)`, and the runtime is about to seal it |
| `"done"` | It ended with `ctx.end`. `output` is its result |
| `"ended"` | Its row left the cases view. `undos` shows its maintained effects being undone |
| `"failed"` | Its newest run failed with `error`. It re-runs when something it read changes |
| `"stopped"` | It was stopped with `Client.stop`. `undos` shows its maintained effects being undone |

| Field | Meaning |
|---|---|
| `waiting_on` | The keys the newest run waits on that are still absent. A live case waits on its timers. `notes` says what each one is, such as an approval or a timer, and the step or iteration that waits |
| `due` | Why the engine is about to run the case again, if it is |
| `pending_requests` | The open approvals of the case, its steps and iterations, and every child under it |
| `held_effects` | `(action, key, why)` for effects of the case and the cases under it that wait: held at the gate (`why` as the engine's `held` view gives it), or admitted, not declared by a newest run that waits or failed, and held by it until that run completes. For a waiting case, `held by a waiting run` and `replaces a version its own waiting case holds` also say what the run waits on |
| `undos` | `(action, effect_id, state)` for effects an undo or `ctx.undo()` is compensating: `"waiting"` before its undo is declared, then the compensating effect's state, `"confirmed"` once undone |
| `voided` | Steps and iterations an automatic undo voided, which run afresh when reached |
| `notices` | `(action, key, effect_id)` for each commit of the case and the cases under it that a live run declares with other args than it was sent with. Nothing is sent for them |
| `sleeps_until` | For a waiting case whose newest run waits only on timers not yet due (a timed wait), the earliest deadline, in epoch ms. The engine accepts such a run as the case's decision until then (`accepted` once it has): what it does not declare is withdrawn. `why` prints "a timed wait until ...: accepted as the decision for now" |
| `holds_because` | For a waiting case that is no timed wait, why: it also waits on a key an answer can bring at any moment, or its timer is already due. Such a run holds what earlier runs declared |
| `children` | What under the case has not finished: each step and iteration the newest run is in, and each child case |
| `finished_children` | The count of sealed steps and iterations and finished children |
| `latest_run` | The newest run, as a `RunSummary` |

## `RunSummary`

```python
@dataclass(frozen=True)
class RunSummary:
    run_id: str
    version: int
    status: str
    finished: bool
    code_version: str | None
    reason: str
    at: int
```

A case's newest run: its `version` within the case (1, 2, ...), `status` (`"done"`, `"pending"` or `"failed"`), whether it returned `ctx.end` (`finished`), the code version it ran, why it ran, and `at`, the logical time it was recorded.

## `ApprovalRequest`

```python
@dataclass(frozen=True)
class ApprovalRequest:
    workflow: str
    case_id: str
    name: str
    queue: str
    fingerprint: str
    show: Any
    material: Any
    scope: str | None = None
```

An open request for a person's decision. `case_id` is where it was asked: the case, followed by `/` and the step or iteration (`scope`) when one asked it. `name` and `queue` are those the body passed. `show` is what to show the reviewer, and `material` the part the answer binds to. `fingerprint` identifies the request: if the body changes the material, the request is replaced by one with another fingerprint, and answers to the old one are ignored.

## `UnknownEffect`

```python
@dataclass(frozen=True)
class UnknownEffect:
    effect_id: str
    workflow: str
    case_id: str | None
    action: str
    key: str
    args: Any
    issue: int
    error: str | None
    at: int
    decision: str | None
    decided_by: str | None
```

An effect in state `unknown`, from `Client.unknown_effects`. `workflow` and `case_id` name a case that declared it: other cases may own it too. `key` is the business key as JSON text and `args` the arguments. `error` is the last error recorded for it, and `at` when it became `unknown`, in epoch milliseconds. `decision` and `decided_by` are the recorded choice and who made it, None before a decision.

## `HeldByWait`

```python
@dataclass(frozen=True)
class HeldByWait:
    workflow: str
    case_id: str
    effect_id: str
    action: str
    key: str
    waits_on: list[str]
```

A confirmed effect a case holds only because its latest run waits, from `Client.held_by_wait`. `waits_on` is what the run waits on, as keys. A body that reads a handle's `confirmed`, a timer's `fired` or an approval's `answered` finishes instead of waiting, and holds nothing.

## `Notice`

```python
@dataclass(frozen=True)
class Notice:
    workflow: str
    case_id: str
    action: str
    key: str
    effect_id: str
    sent: Any
    declared: Any
```

A commit a live run declares again with other args than it was sent with, from `Client.notices`. `key` is the business key as JSON text, `effect_id` the committed effect, `sent` the args it was sent with and `declared` the args the run declares now. Args that differ only in the action's `detail=` fields are no notice.

## `RolloutPlan`

```python
@dataclass
class RolloutPlan:
    workflow: str
    to: str
    open_cases: int
    unchanged: int
    requests_withdrawn: int
    requests_asked: int
    effects_declared: int
    calls_reasked: int
    confirmed_effects_undone: int
    conflicts: int
    sealed_steps_kept: int
    failed: int
    cases: list[CaseDiff]
```

The preview of moving `workflow`'s open cases to code version `to`, imported from `mz_workflows.runtime.rollout`. `open_cases` counts the cases the rollout moves, and `unchanged` those whose new code declares and asks exactly what they do on the current version. The other counts sum the per-case lists of `cases`. `str()` renders a summary. An apply refuses a plan whose `confirmed_effects_undone` is above zero.

Each `CaseDiff` has `workflow`, `case_id`, `changed`, and lists: `requests_withdrawn`, `requests_asked`, `effects_declared` (effects the case does not declare on the current version and that never passed the gate), `effects_withdrawn`, `confirmed_effects_undone` (withdrawn, confirmed, with `undo=`, and not committed), `calls_reasked` (observations, by fingerprint, the new code makes that the case has not made, each of which runs its observable), `conflicts`, `sealed_steps_kept`, `children_started`, `children_withdrawn`, and `failed`, a map from case to the error the new code fails with.

## `RolloutRefused`

```python
class RolloutRefused(Exception):
    plan: RolloutPlan
```

Raised by `Client.rollout` when applying would undo confirmed work. `plan` says which. Nothing was written. Pass `force=True` to apply anyway.
