# Client

This page is the reference for `Client`, the application-side connection to a deployed engine, and the types it returns. Applications use it to start cases, send events, answer approvals and read results. Operators use it to pause the gate, resolve conflicts, decide unknown effects and roll out code. Step-by-step operator procedures and the matching CLI commands are in [Operations](../operations/index.md).

Every `Client` call is plain SQL against the engine schema, so any SQL client can do the same. Every write is visible to the runtime as soon as Materialize ingests it, and no call waits for a workflow to react, except `CaseHandle.result`. The client sets `transaction_isolation = 'strict serializable'` on its connection.

```python
from datetime import timedelta
from mz_agents.client import Client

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

Sends an event named `name` to a case. `payload` is any JSON-able value. Bodies read it with `ctx.events(name)`, `ctx.signal(name)` or `ctx.each` over the events.

#### `Client.cancel`

```python
def cancel(self, workflow: Workflow | str, case_id: str) -> None
```

Cancels a case, however it was started, whether it is running, kept open or finished. The case ends for good: it never runs again, even if its row or a `start` names it again. Its effects not yet sent are withdrawn. Its committed effects, and those of the steps, iterations and unfinished children it reaches, become orphans: each one whose action declares `undo=` is undone, newest confirmed first, and the others go to the workflow's revisit handler. A child that finished as its own case is not undone, nor is an effect another case still owns. Also `mz-agents cancel`.

#### `Client.result`

```python
def result(self, workflow: Workflow | str, case_id: str) -> CaseResult | None
```

The case's result, or `None` while it has neither finished nor failed.

#### `Client.describe`

```python
def describe(self, workflow: Workflow | str, case_id: str) -> CaseDescription
```

Where a case stands and what it waits for, from one consistent read of the engine. `print()` it for the text `mz-agents why` shows. Also `CaseHandle.describe`. **Raises** `ValueError` for an empty `case_id`.

### Approvals

#### `Client.approvals`

```python
def approvals(self, queue: str | None = None) -> list[ApprovalRequest]
```

The open approval requests, of every queue or of `queue`, in no particular order. A request leaves the list once answered, when its body stops asking for it, when its case does not stand, or when its case finishes.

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

Answers an approval request, given as an `ApprovalRequest` or its fingerprint. With `"edited"`, pass the replacement for `show` as `edited`. The body receives it as `Decision.edited`. `approver` names who answered. `note` is free text. `shown` is what the reviewer was actually shown, recorded for audit. A later answer to the same request replaces an earlier one. An answer to a request the body has replaced has no effect. **Raises** `ValueError` for another `outcome`.

### The gate

#### `Client.pause`

```python
def pause(self, *, workflow: Workflow | str | None = None, action: str = "*") -> None
```

Holds matching effects at the gate until `resume`. `workflow=None` matches every workflow, and `action="*"` every action. Effects already sent are not affected, and bodies keep running.

#### `Client.resume`

```python
def resume(self, *, workflow: Workflow | str | None = None, action: str = "*") -> None
```

Lifts a pause. Pass the same `workflow` and `action` as the `pause`: only an exact match is removed.

#### `Client.resolve_conflict`

```python
def resolve_conflict(self, action: str, key: str, effect_id: str, *, resolver: str) -> None
```

Settles a conflict: effects of one action under one business key with different arguments, which the gate holds under `on_conflict="hold"`. `effect_id` becomes the one version of (`action`, `key`) the gate may send, and `resolver` names who chose. `key` is the business key text, as the engine's `conflicts` view shows it. Once a key has a resolution, only resolved versions of it are sent.

It also hands the key of a `failed` effect to another version. A `failed` effect keeps its business key against every version but its reissue. `resolve_conflict` accepts a key whose holder is `failed`, also when no version of it is contended, and the version it names may then be sent. It refuses a key whose holder is `unknown`: that effect may have written, and only [`Client.decide`](#clientdecide) settles it.

**Raises** `ValueError` when the key's holder is `unknown`.

#### `Client.unknown_effects`

```python
def unknown_effects(self) -> list[UnknownEffect]
```

The effects that ended `unknown`, one [`UnknownEffect`](#unknowneffect) each, with the decision each has, if any. An `unknown` effect stays `unknown` after a decision, so a decided effect remains in the list with its decision. Undos that ended `unknown` are listed too.

```python
for e in client.unknown_effects():
    if e.decision is None:
        print(e.effect_id, e.action, e.args)
```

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

Records the operator's decision for an `unknown` effect. A body awaiting the effect in the default `on_unknown="wait"` mode applies it:

| `choice` | Meaning | The awaiting body |
|---|---|---|
| `"done"` | The write was found at the target. `result` is what the action would have returned | receives `result` |
| `"reissue"` | Send the effect again under a new issue. Both requests may have written | receives the reissue's outcome |
| `"abandon"` | Give the effect up | gets `EffectAbandonedError` |

`by` names who decided, and `note` is free text. A decision is written once, only while the effect is `unknown`, and never changes. The check and the write are one strictly serializable transaction. Also `mz-agents decide`.

**Raises** `ValueError` when the effect is not `unknown`, when it already has a decision, or when `result` is given for a choice other than `"done"`.

```python
client.decide("9f86d081884c7d65", "done", by="ann", result={"refund_id": "re_123"}, note="found at the provider")
```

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
    endpoint: str | EndpointClient | None = None,
    secret: str | None = None,
    models: Mapping[str, str] | None = None,
) -> RolloutPlan | None
```

Moves the open cases of `workflow` to code version `to`, which re-runs each moved case on that version.

| Parameter | Meaning |
|---|---|
| `to` | The target code version |
| `plan` | Return a `RolloutPlan` of what moving the cases would change, and write nothing |
| `canary_percent` | Move only this percent of cases, picked by case ID. The rest keep the current version |
| `drain` | Cases that have already run keep the version they ran |
| `force` | Skip the plan and apply. Returns `None` |
| `endpoint` | The URL, or client, of the endpoint serving `to`. A rollout that moves no case needs none |
| `secret` | That endpoint's bearer secret |
| `models` | Each model alias's version for the plan. Default: the newest recorded per alias |

Without `plan` or `force`, it plans first and raises `RolloutRefused`, writing nothing, when the new code would undo or revisit a confirmed effect. Otherwise it writes the rollout row and returns the plan. Derived `revisit:`, `undo:` and `hold:` cases run the live version of the workflow they act for. Also `mz-agents rollout plan` and `mz-agents rollout apply`.

```python
print(client.rollout("order_exception", "refunds-4", plan=True, endpoint="http://refunds-4:8765"))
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
    def cancel(self) -> None
    def describe(self) -> CaseDescription
```

A name for one case, from `Client.start`, `Client.case` or `Simulation.start`. Making one writes nothing, and a handle for a case that does not exist waits until it does.

- **`result(timeout=None)`** waits until the case has a result and returns it, or raises `TimeoutError` after `timeout` of real time. `None` waits for as long as it takes. A `"failed"` result is returned as soon as the case's latest run fails, and is not final.
- **`send`**, **`cancel`**, **`describe`** are `Client.send`, `Client.cancel` and `Client.describe` for this case.

## `CaseResult`

```python
@dataclass(frozen=True)
class CaseResult:
    status: Literal["done", "failed"]
    output: Any = None
    error: Any = None
```

A case's result. `"done"`: the case finished, and `output` is its return value as JSON. `"failed"`: the case's latest run raised, and `error` describes it. A failed case is not final: it runs again when anything that run read changes.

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
    children: list[CaseDescription] = []
    finished_children: int = 0

CaseStatus = Literal["absent", "new", "waiting", "open", "sealing", "done", "failed", "cancelled"]
```

Where a case stands and what it waits for. `str()` renders it as `mz-agents why` prints it.

| `status` | Meaning |
|---|---|
| `"absent"` | No case of this ID exists, and none ever ran |
| `"new"` | The case exists and has not run |
| `"waiting"` | Its newest run waits, on `waiting_on` |
| `"open"` | Its newest run returned, and the case stays reactive under `ctx.keep_open` until a deadline |
| `"sealing"` | Its newest run returned, and the engine is about to accept it |
| `"done"` | Finished. `output` is its result |
| `"failed"` | Its newest run failed with `error`. It runs again when something it read changes |
| `"cancelled"` | Cancelled. `undos` shows its committed effects being undone |

| Field | Meaning |
|---|---|
| `waiting_on` | The keys the newest run waits on that are still absent. `notes` says what each one is, such as an approval, an operator's decision on an `unknown` effect, or a timer, and the step or iteration that waits |
| `due` | Why the engine is about to run the case again, if it is |
| `pending_requests` | The open approvals of the case, its steps and iterations, and every child under it |
| `held_effects` | `(action, key, why)` for effects of the case and the cases under it that wait at the gate or are held by a run that waits or failed |
| `undos` | `(action, effect_id, state)` for effects being compensated |
| `voided` | Steps and iterations an automatic undo voided, which run afresh when reached |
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

A case's newest run: its `version` within the case (1, 2, ...), `status` (`"done"`, `"pending"` or `"failed"`), whether it asked to end the case, the code version it ran, why it ran, and `at`, the logical time it was recorded.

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
    case_id: str
    action: str
    key: str
    args: Any
    issue: int
    error: str | None
    at: datetime
    decision: Literal["done", "reissue", "abandon"] | None
    decided_by: str | None
```

An effect that ended `unknown`, from `Client.unknown_effects`.

| Field | Meaning |
|---|---|
| `effect_id` | The effect, as `Client.decide` takes it |
| `workflow`, `case_id` | A case that declared the effect. Effects are shared by content, so other cases may own it too |
| `action` | The action's name |
| `key` | The business key as JSON text, as the `conflicts` view shows it |
| `args` | The effect's arguments as JSON |
| `issue` | The effect's issue number |
| `error` | The last error the action body or the runtime reported, if any |
| `at` | When the effect became `unknown` |
| `decision`, `decided_by` | The operator's decision and who made it, or `None` before one is made |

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
    model_calls_reasked: int
    committed_effects_undone: int
    committed_effects_revisited: int
    conflicts: int
    sealed_steps_kept: int
    failed: int
    cases: list[CaseDiff]
```

The preview of moving `workflow`'s open cases to code version `to`, imported from `mz_agents.runtime.rollout`. `open_cases` counts the cases the rollout moves, and `unchanged` those whose new code declares and asks exactly what they do on the current version. The other counts sum the per-case lists of `cases`. `str()` renders a summary. An apply refuses a plan whose `committed_effects_undone` or `committed_effects_revisited` is above zero.

Each `CaseDiff` has `workflow`, `case_id`, `changed`, and lists: `requests_withdrawn`, `requests_asked`, `effects_declared` (effects the case does not declare on the current version and that never passed the gate), `effects_withdrawn`, `committed_effects_undone` (withdrawn, confirmed, with `undo=`), `committed_effects_revisited` (withdrawn, confirmed, without `undo=`), `model_calls_reasked`, `conflicts`, `sealed_steps_kept`, `children_started`, `children_withdrawn`, and `failed`, a map from case to the error the new code fails with.

## `RolloutRefused`

```python
class RolloutRefused(Exception):
    plan: RolloutPlan
```

Raised by `Client.rollout` when applying would undo or revisit committed work. `plan` says which. Nothing was written. Pass `force=True` to apply anyway.
