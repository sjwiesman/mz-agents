# Testing

This page is the reference for the testing observables in `mz_workflows.testing`: `run_step` and `check_stable`, which run workflow code in memory, and `Simulation`, which runs the real engine and runtime on a compressed clock. For worked examples, see [Testing workflows](../programming/testing.md).

```python
from mz_workflows.testing import Simulation, check_stable, run_step
```

`mz_workflows.testing` exports `Simulation`, `Table`, `ObservableScript`, `ActionScript`, `run_step`, `check_stable`, `StepRun`, `LocalWorld`, `LocalTable`, `LocalEffect`, `LocalRequest` and `DEFAULT_URL`.

## In memory

`run_step` and `check_stable` run a body exactly as a worker runs it, with keys answered from memory instead of the engine. They need no Materialize. They do not model durations passing, the gate, or any write: an effect happens as soon as it is answered, and `now` does not move: a timer whose deadline is at or before `now` fires, and a later one never does.

### `run_step`

```python
def run_step(
    fn: Workflow | StepFn[Any],
    *args: Any,
    rows: Mapping[View[Any], Any] | LocalWorld | None = None,
    answers: Mapping[Any, Any] = {},
    now: datetime | None = None,
    events: Mapping[str, Sequence[Any]] = {},
    app: App | None = None,
    case_id: str = "case",
    standing: StepRun | None = None,
) -> StepRun
```

Runs a `@wf.step` function on `args`, or a workflow's body on its one input, in memory, and returns what it did.

| Parameter | Meaning |
|---|---|
| `fn` | A `StepFn`, or a `Workflow` to run its body |
| `args` | The step's arguments, or the body's one input |
| `rows` | Each view's rows, in any form [`LocalWorld`](#localworld) takes. A view with no entry has no rows. A workflow with a case relation reads its input as the row `case_id` of that relation |
| `answers` | Answers to what the code waits on, by key. See below |
| `now` | `ctx.now`. Default: the wall clock |
| `events` | Event payloads by name, for `ctx.events` and `ctx.signal` |
| `app` | The `App` of the code, for its views, `changes=` lint, `undo=` and children. Default: the one `App` at module level in the body's module that serves the workflow, else one built from that module's declarations |
| `case_id` | The case ID |
| `standing` | An earlier done run of the case, as `run_step` returned it: what `ctx.standing()` reads, and what a pending run holds (`StepRun.holds`). Default: nothing stands |

**Answers**:

| Waits on | Key | Value |
|---|---|---|
| An observation | The `Observable` or its name | The result, or a callable taking the args |
| An approval | Its name | A `Decision`, or `"approved"`, `"rejected"` or `"edited"` |
| An awaited effect | The `Action` or its name | The action's result |
| A child | The `Workflow` or its name | The child's output. Without an answer, a child the app serves runs in memory |

An answer that is an exception is an error result: the observation raises, or the effect fails. An `OutcomeUnknownError` answer leaves the effect `unknown`. What no answer covers stays unanswered, and the run is `"pending"` there. Steps and iterations run inline, and one that ends is sealed at once.

**Raises** `TypeError` for something other than a `Workflow` or a step, `RuntimeError` when the code fetches keys more than 64 times in one run or nests children deeper than 16, and `AssertionError` when a pending run awaits an effect whose business key a standing effect of its case holds with other args: the engine would hold the standing one while the run waits, and never send the awaited one. `check_stable` fails the same way.

```python
run = run_step(triage, ticket, rows={orders: {"o-1": order}},
               answers={classify: Intent(kind="damaged", claims=[]), track: Tracking(status="lost")})
assert run.status == "done" and run.effects == []
```

### `check_stable`

```python
def check_stable(
    wf: Workflow,
    input: Any,
    world: Mapping[View[Any], Any] | LocalWorld,
    answers: Mapping[Any, Any] = {},
    apply: Mapping[Action[Any, Any] | str, Callable[[LocalWorld, Any], Any]] = {},
    *,
    events: Mapping[str, Sequence[Any]] = {},
    app: App | None = None,
    case_id: str = "case",
    now: datetime | None = None,
) -> StepRun
```

Checks that the effects a body declares do not change its mind once they happen. It runs the body on `input` against `world` as `run_step` does, then lets every declared effect happen: `apply[action](world, args)` changes the world as the action would, and the effect is confirmed with what `apply` returned. An action without an entry changes nothing. It runs the body again, and repeats until a run declares no new effect. A step or iteration that ended keeps its result, as in the engine. Returns the last run.

`apply` functions must be sync. An effect whose answer in `answers` is an exception fails instead of happening, or ends `unknown` for an `OutcomeUnknownError`.

**Raises** `AssertionError` naming the first declaration (an effect, an approval, an awaited observation, a step or a child) that a run stops making after effects happened, with the reads that changed. Also when the body fails, and when the body still declares new effects after 32 passes. Raises `TypeError` if an `apply` function returns an awaitable.

```python
check_stable(wf, ticket, world={orders: {...}, payments: {...}}, answers={...},
             apply={refund: lambda w, r: w.table(payments).update(r.order_id, refunded_cents=r.amount_cents)},
             app=APP)
```

### `StepRun`

```python
@dataclass
class StepRun:
    status: Literal["done", "pending", "failed"]
    output: Any = None
    error: str | None = None
    effects: list[LocalEffect] = []
    requests: list[LocalRequest] = []
    reads: list[str] = []
    logs: list[LogEntry] = []
    finished: bool = False
    holds: list[LocalEffect] = []
    sleeps_until: int | None = None

    def effects_of(self, action: Action[Any, Any] | str) -> list[Any]
```

What one in-memory run did. `output` is what a done run returned, as JSON. `error` is why a failed run failed. `effects` and `requests` cover the run and every step, iteration and child it reached. `reads` are the keys the run itself read. `sleeps_until` is set, in epoch ms, for a timed wait: a pending run that waits only on timers not yet due, which the engine accepts as the case's decision until that deadline. `holds` lists, for a pending run that is no timed wait, the effects of its case's standing run that it does not declare: the engine holds them as they stand while the run waits. A timed wait holds nothing, and becomes what stands, with the output of the done run before it. `finished` is whether the run returned `ctx.end`. A run that returns without it leaves its case live, and `output` is the case's current outcome. `effects_of(action)` returns the args of the declared effects of one action.

### `LocalEffect`

```python
@dataclass(frozen=True)
class LocalEffect:
    action: str
    args: Any
    effect_id: str
    key: str
    workflow: str
    case_id: str
    issue: int = 0
    compensates: str | None = None
```

An effect a run declared. `args` are decoded into the action's args type when the app serves the action, else JSON. `key` is the business key text. `workflow` and `case_id` name the case that declared it.

### `LocalRequest`

```python
@dataclass(frozen=True)
class LocalRequest:
    kind: Literal["person", "observe"]
    name: str
    workflow: str
    case_id: str
    detail: Any = None
```

Something a run waits on that `answers` did not answer. `kind` is `"person"` for an approval and `"observe"` for an observation. `name` is the approval's or the observable's name. `detail` is what the approval shows, or the observable's args.

### `LocalWorld`

```python
class LocalWorld:
    views: list[View[Any]]
    def __init__(self, rows: Mapping[View[Any], Any] | None = None) -> None
    def add(self, view: View[Any], spec: Any) -> None
    def table(self, view: View[Any]) -> LocalTable
```

The rows a body reads in memory, by relation. `rows` maps each view to its rows: a mapping from key to row, or a sequence of rows that carry the view's key column. A row is a mapping, a pydantic model or a dataclass. `add` adds rows of a view in the same forms. `table` returns the view's rows to read and change.

### `LocalTable`

```python
class LocalTable:
    def get(self, key: Any) -> Any
    def insert(self, row: Any, key: Any = None) -> None
    def update(self, key: Any, **fields: Any) -> None
    def delete(self, key: Any) -> None
```

One relation of a `LocalWorld`. Keys are Python values.

- **`get(key)`** returns the row as the view's row model, or `None`.
- **`insert(row, key=None)`** adds or replaces a row. Its key is `key`, else the row's key column. Raises `ValueError` when neither gives one.
- **`update(key, **fields)`** sets fields on a row. Raises `KeyError` when there is no such row.
- **`delete(key)`** removes the row, if there is one.

## On the real engine

### `Simulation`

```python
class Simulation:
    def __init__(
        self,
        *workflows: Workflow,
        actions: Sequence[Action] = (),
        observables: Sequence[Observable] = (),
        views: Sequence[View] = (),
        url: str | None = None,
        time_scale: float = 600.0,
        maintenance_every: timedelta | None = None,
        retention: timedelta = timedelta(days=7),
        max_fetches: int = 8,
        runtimes: int = 1,
        eager_calls: int = 4,
        invoke_concurrency: int = 16,
        call_concurrency: int = 128,
        workers: int = 1,
    ) -> None
```

Runs workflows on the real engine and runtime, for tests. It creates a scratch database on the Materialize at `url` (default `$MZ_URL`, else `DEFAULT_URL`, a local one), creates a table for every relation the views and case relations declare (the key column as text, every other column as jsonb), deploys the engine, starts the runtime, and connects in-process workers serving the workflows to it. Action and observable bodies are replaced by scripts. Use it as a context manager. `close()` stops the runtime and drops the database.

| Parameter | Meaning |
|---|---|
| `workflows`, `actions`, `observables`, `views` | What to serve, as for `App`. The first code version is `"sim"` |
| `url` | The Materialize to use |
| `time_scale` | How many times faster than real time durations pass. At 600, ten minutes take one second |
| `maintenance_every` | Runs maintenance on this real-time schedule. Default: never. `maintain()` runs it once |
| `retention` | Real time after which maintenance archives a case that ended by `ctx.end`, by its row leaving or by `stop` |
| `max_fetches` | The fetches one invocation's read answers before it restarts, as in the runtime's configuration |
| `runtimes` | Run this many runtimes against one engine |
| `eager_calls` | The calls one invocation answers inline, as in the runtime's configuration |
| `invoke_concurrency`, `call_concurrency` | As in the runtime's configuration |
| `workers` | Connect this many workers of each code version to each runtime |

**Raises** `ValueError` for a `time_scale` that is not positive.

Writes (`table`, `cases`, `start`, `stop`, `respond`) return at once. `send` returns once the runtime has published the event, so every run that starts afterwards sees it. Call `settle` or `advance` before asserting on what the workflows did.

**Time.** Materialize's clock cannot be stopped, so time is compressed: every duration the SDK uses (settle windows, sleeps, timeouts, `expire_after`, budget windows, `retain`) is divided by `time_scale`. Absolute times are not scaled: `ctx.sleep_until` waits for the real wall-clock time. Deadlines fire up to about a second of real time late, so a scale that makes the durations a test cares about shorter than a second makes the test flaky.

#### World and cases

| Method | Meaning |
|---|---|
| `table(view) -> Table` | The world relation of `view`, to insert, update and delete rows |
| `cases(workflow) -> Table` | The case relation of `workflow`. Inserting a row starts a case, deleting it ends the case (after the workflow's `grace`) unless it ended with `ctx.end`, and inserting it again later starts a new case. Raises `ValueError` if the workflow has none |
| `start(workflow, case_id, input=None) -> CaseHandle` | As `Client.start`. The handle's `result(timeout)` settles while it waits |
| `case(workflow, case_id) -> CaseHandle` | As `Client.case` |
| `send(workflow, case_id, name, payload=None)` | As `Client.send`, and waits until the event is published |
| `stop(workflow, key)` | Stops a case, however it was started, as `Client.stop`: for a workflow with a case relation, the newest stay of the row `key` |

#### Scripts

| Method | Returns |
|---|---|
| `observable(observable) -> ObservableScript` | The [script](#observablescript) of a served observable |
| `action(action) -> ActionScript` | The [script](#actionscript) of a served action |

#### Running

| Method | Meaning |
|---|---|
| `settle(timeout=timedelta(seconds=30))` | Waits until the runtime has nothing left to do: no case due, no call open, no effect eligible or in flight, no case waiting to be sealed. Effects still in their settle window and timers not yet due wait for `advance`. Raises `TimeoutError` after `timeout` of real time, and re-raises the runtime's error if it crashed. Raises `AssertionError` when the engine has notices (`notices()`): a commit declared again with other args, which usually means a cases view whose rows never leave |
| `advance(by)` | Lets `by` pass, scaled by `time_scale`, then settles |
| `restart()` | Stops the runtime and starts a new one on the same database, as after a crash or a deploy, and connects the workers to it. Work in flight is abandoned and recovered as a production runtime recovers it |
| `fail_requests(kind, *, refuse=False, timeout=False, after_running=False, times=1)` | Makes the next `times` items of `kind` (`"invoke"`, `"observe"`, `"act"`) the runtime sends fail. By default the worker answers that it failed the item, and with `timeout` that the item passed its deadline: either way the body did not run and the runtime has no answer from it. With `refuse`, the worker refuses the item as one it does not serve, which parks that work until the runtime restarts. With `after_running`, the worker runs the item first and only its answer is lost, so an action body runs and the runtime cannot tell |
| `maintain()` | Runs the engine's maintenance once, with the simulation's `retention` |

#### Inspecting

| Method | Meaning |
|---|---|
| `result(workflow, case_id) -> CaseResult \| None` | How the case ended, or `None` while it is still live, as `Client.result` |
| `outcome(workflow, key) -> Any` | The case's current outcome, as `Client.outcome` |
| `stays(workflow, key) -> list[str]` | The case IDs of every stay of the row `key`, oldest first, as `Client.stays` |
| `notices() -> list[tuple]` | The engine's notices: `(workflow, case_id, action, key)` of each commit a live run declares again with other args than the ones sent |
| `output(workflow, case_id, step=None, *args, key=None, scope=None) -> Any` | What a case ended with, as JSON, once it is sealed, else `None`. With `step`, the sealed output of `ctx.step(step, *args, key=key)`. With `scope`, the sealed output of that scope, such as `"each:turns:0"` |
| `approvals(queue=None) -> list[ApprovalRequest]` | As `Client.approvals`, ordered by case and name |
| `respond(approval, outcome, *, approver="sim", note=None, edited=None, shown=None)` | As `Client.respond`, `ApprovalClosedError` included |
| `describe(workflow, case_id) -> CaseDescription` | As `Client.describe`. Settle first to describe a case at rest |
| `effects(action) -> list[dict]` | Every effect of `action` ever declared, as `{"effect_id", "args", "status"}`. `status` is `"emitted"` (wanted, not yet admitted), `"dropped"` (not wanted, never admitted), or the effect's state: `"admitted"`, `"attempting"`, `"confirmed"`, `"failed"`, `"unknown"` or `"compensated"` |
| `client` | A `Client` on the simulation's database, for `pause`, `resume` and `resolve_conflict` |

#### Workers

| Member | Meaning |
|---|---|
| `workers` | The connected workers, a list. Each has a `code_version` |
| `stop_workers(code_version=None, *, drain=False)` | Disconnects every worker, or those of `code_version`, and keeps them away across a `restart` until `start_workers`. By default they go as a crashed process does: what they were running gets no answer. With `drain`, they answer what they have first. Work for a version with no worker waits |
| `start_workers(code_version=None)` | Connects fresh workers of every code version, or of `code_version` |
| `kill_worker(worker)` | Disconnects one of `workers` as a crash does: what it was running gets no answer |
| `sent(kind) -> int` | How many items of `kind` (`"invoke"`, `"observe"`, `"act"`) the running runtimes handed to workers |

`settle` does not wait for work whose code version has no worker connected, so a test can stop the workers, change data, settle, and assert that `sent` did not move.

#### Code versions

| Method | Meaning |
|---|---|
| `deploy(*workflows, code_version, actions=(), observables=(), views=(), replace=False)` | Deploys `workflows` at `code_version` beside the code already deployed, restarts the runtime and connects workers serving the new version. Actions and observables share the scripts of those served under the same name. A workflow served by one version stays pinned to it until a rollout moves it. With `replace`, the new code replaces every deployed version, as `mz-workflows deploy --replace` does, and every open case re-runs on it. Raises `ValueError` for a version already served |
| `retire(code_version, *, force=False) -> dict[str, int]` | Removes `code_version` from the deployed set, as `mz-workflows retire` does, disconnects its workers and restarts the runtime. Returns what still named the version, counted by kind. Raises `RetireRefused` (`mz_workflows.runtime.deploy`) while a rollout, an open case, an effect in flight or an open call names it, unless `force` |
| `rollout(workflow, to, *, plan=False, canary_percent=0, drain=False, force=False) -> RolloutPlan \| None` | As `Client.rollout`, against the app this simulation serves at `to`. Raises `ValueError` if it serves no such version. Settle afterwards |

### `Table`

```python
class Table:
    def insert(self, row: Any) -> None
    def update(self, key: Any, **fields: Any) -> None
    def delete(self, key: Any) -> None
```

A world relation of a `Simulation`, from `sim.table(view)` or `sim.cases(wf)`. Keys are Python values. Every other value is stored as jsonb.

- **`insert(row)`** inserts a row, given as a mapping, a pydantic model or a dataclass. Only the key and declared columns are written.
- **`update(key, **fields)`** sets fields on the row with this key.
- **`delete(key)`** deletes the row. Deleting the row of a case relation ends its case after the workflow's `grace`, and its maintained effects are undone. A case that ended with `ctx.end` is not changed.

### `ObservableScript`

```python
class ObservableScript:
    def returns(self, value: Any) -> ObservableScript
    def raises(self, error: Exception) -> ObservableScript
    def calls(self) -> list[tuple]
```

An observable's scripted body, from `sim.observable(observable)`, for a model behind an observable as for any other. Unscripted, it returns `None`.

- **`returns(value)`**: each call returns `value`, or `value(*args)` if it is callable.
- **`raises(error)`**: each call raises `error`. `PermanentError` is recorded at once. Anything else is retried per the observable's `Retry` first.
- **`calls()`**: the positional args of every call that reached the body, retries included.

### `ActionScript`

```python
class ActionScript:
    def succeeds(self, apply: Callable[[Any], Any] | None = None) -> ActionScript
    def fails(self, *, permanent: bool = True) -> ActionScript
    def unknown(self) -> ActionScript
    def lost_response(self, apply: Callable[[Any], Any] | None = None) -> ActionScript
    def runs(self, body: Callable[[Any, str], Any]) -> ActionScript
    def wrote(self, args: Any, idempotency_key: str) -> None
    def calls(self) -> list[Any]
    def applied(self) -> list[Any]
```

An action's scripted body, from `sim.action(action)`. Unscripted, every call succeeds.

- **`succeeds(apply=None)`**: each call succeeds. `apply(args)`, sync or async, writes the effect's consequence into the world, for example with `sim.table(...)`, which is how a later read sees it.
- **`fails(permanent=True)`**: each call raises `PermanentError`, so the effect fails at once, or with `permanent=False`, `RetryableError`, so it is retried per its `Retry`.
- **`unknown()`**: each call raises `OutcomeUnknownError` without writing.
- **`lost_response(apply=None)`**: each call writes, as `succeeds(apply)` does, then raises `TimeoutError`: the target did the work and the answer never came back.
- **`runs(body)`**: each call runs `body(args, idempotency_key)`, sync or async. Its return value is the result, and what it raises is classified like a real action body's exception. A call that returns counts as a write. One that raises counts only when `body` called `wrote(args, idempotency_key)` before raising.
- **`wrote(args, idempotency_key)`**: records that the target applied this call's write, for a `runs` body that writes and then raises.
- **`calls()`**: the args of every attempt the target received, retries included.
- **`applied()`**: what a deduplicating target would have done: the args of each distinct idempotency key whose write ran, whether or not its call then returned.

```python
sim.action(refund).succeeds(lambda r: sim.table(payments).update(r.order_id, refunded_cents=r.amount_cents))
sim.action(send_email).fails()
sim.action(refund).lost_response()
sim.action(reship).runs(lambda args, key: f"TRK-{args.order_id}")
```

A test of a cases view checks stays and outcomes:

```python
sim.cases(stock).insert({"sku": "sku-9", "on_hand": 2})
sim.settle()
sim.cases(stock).delete("sku-9")
sim.advance(timedelta(minutes=10))         # past the workflow's grace
sim.cases(stock).insert({"sku": "sku-9", "on_hand": 1})
sim.settle()
assert sim.stays(stock, "sku-9") == ["sku-9", "sku-9~1"]
assert sim.outcome(stock, "sku-9") == "ordered"
```
