# API reference

This reference lists every public name of the mz-agents Python SDK, the application `Client` and the testing tools, with exact signatures, parameters, return values and exceptions. It is for developers who know what they want to do and need the precise contract. For worked how-tos, see the [programming guide](../programming/index.md).

## Imports

The workflow-authoring API is importable from `mz_agents` or `mz_agents.sdk`. The two export the same names.

```python
from mz_agents import Ctx, Workflow, action, tool, view
```

The application client lives in `mz_agents.client`, and the testing tools in `mz_agents.testing`.

```python
from mz_agents.client import Client
from mz_agents.testing import Simulation, check_stable, run_step
```

## Pages

| Page | Covers |
|---|---|
| [Declarations](declarations.md) | `Workflow`, `StepFn`, `view`, `View`, `action`, `Action`, `tool`, `Tool`, `Retry`, `Idempotent`, `NotIdempotent`, `Budget`, `Rate`, `Changes`, `Revisit`, `CommittedEffect`, `EffectState` |
| [Ctx](ctx.md) | `Ctx` and every `ctx.*` method, `Pending`, `EffectHandle`, `Decision`, `ApprovalOutcome`, `Each`, `Loop`, `Iteration`, `Events`, `LogLevel` |
| [Errors](errors.md) | The full exception hierarchy |
| [Endpoint](endpoint.md) | `Endpoint`, `serve`, the HTTP routes |
| [Client](client.md) | `Client`, `CaseHandle`, `CaseResult`, `CaseDescription`, `RunSummary`, `ApprovalRequest`, `UnknownEffect`, `RolloutPlan`, `RolloutRefused` |
| [Testing](testing.md) | `Simulation`, `Table`, `ModelScript`, `ToolScript`, `ActionScript`, `run_step`, `check_stable`, `StepRun`, `LocalWorld`, `LocalTable`, `LocalEffect`, `LocalRequest` |

CLI commands and operator procedures are in [Operations](../operations/index.md).

## Every name exported from `mz_agents` and `mz_agents.sdk`

| Name | Kind | Reference |
|---|---|---|
| `Workflow` | class | [Declarations](declarations.md#workflow) |
| `StepFn` | class | [Declarations](declarations.md#stepfn) |
| `View` | class | [Declarations](declarations.md#view-class) |
| `view` | function | [Declarations](declarations.md#view-function) |
| `action` | decorator | [Declarations](declarations.md#action-decorator) |
| `Action` | class | [Declarations](declarations.md#action-class) |
| `tool` | decorator | [Declarations](declarations.md#tool-decorator) |
| `Tool` | class | [Declarations](declarations.md#tool-class) |
| `Changes` | class | [Declarations](declarations.md#changes) |
| `Retry` | class | [Declarations](declarations.md#retry) |
| `Idempotent` | class | [Declarations](declarations.md#idempotent) |
| `NotIdempotent` | class | [Declarations](declarations.md#notidempotent) |
| `Budget` | class | [Declarations](declarations.md#budget) |
| `Rate` | class | [Declarations](declarations.md#rate) |
| `Revisit` | class | [Declarations](declarations.md#revisit) |
| `CommittedEffect` | class | [Declarations](declarations.md#committedeffect) |
| `EffectState` | type alias | [Declarations](declarations.md#effectstate) |
| `Ctx` | class | [Ctx](ctx.md) |
| `Pending` | class | [Ctx](ctx.md#pending) |
| `EffectHandle` | class | [Ctx](ctx.md#effecthandle) |
| `Decision` | class | [Ctx](ctx.md#decision) |
| `ApprovalOutcome` | type alias | [Ctx](ctx.md#approvaloutcome) |
| `Each` | class | [Ctx](ctx.md#each-and-loop) |
| `Loop` | class | [Ctx](ctx.md#each-and-loop) |
| `Iteration` | class | [Ctx](ctx.md#iteration) |
| `Events` | class | [Ctx](ctx.md#events) |
| `LogLevel` | type alias | [Ctx](ctx.md#ctxlog) |
| `Endpoint` | class | [Endpoint](endpoint.md#endpoint) |
| `serve` | function | [Endpoint](endpoint.md#serve) |
| `MzAgentsError` | exception | [Errors](errors.md#mzagentserror) |
| `UsageError` | exception | [Errors](errors.md#usageerror) |
| `ModelError` | exception | [Errors](errors.md#modelerror) |
| `ToolError` | exception | [Errors](errors.md#toolerror) |
| `ToolTimeoutError` | exception | [Errors](errors.md#tooltimeouterror) |
| `EffectError` | exception | [Errors](errors.md#effecterror) |
| `EffectFailedError` | exception | [Errors](errors.md#effectfailederror) |
| `EffectUndoneError` | exception | [Errors](errors.md#effectundoneerror) |
| `EffectAbandonedError` | exception | [Errors](errors.md#effectabandonederror) |
| `EffectUnknownError` | exception | [Errors](errors.md#effectunknownerror) |
| `EffectSupersededError` | exception | [Errors](errors.md#effectsupersedederror) |
| `EffectTimeoutError` | exception | [Errors](errors.md#effecttimeouterror) |
| `ChildFailedError` | exception | [Errors](errors.md#childfailederror) |
| `ChildInputMismatchError` | exception | [Errors](errors.md#childinputmismatcherror) |
| `ChildTimeoutError` | exception | [Errors](errors.md#childtimeouterror) |
| `StepInputChangedError` | exception | [Errors](errors.md#stepinputchangederror) |
| `SignalTimeoutError` | exception | [Errors](errors.md#signaltimeouterror) |
| `RetryableError` | exception | [Errors](errors.md#retryableerror) |
| `PermanentError` | exception | [Errors](errors.md#permanenterror) |
| `OutcomeUnknownError` | exception | [Errors](errors.md#outcomeunknownerror) |

## Conventions

- **Durations** are `datetime.timedelta`. **Absolute times** are timezone-aware `datetime.datetime` values. A naive datetime raises `UsageError`.
- **JSON-able** means a value the SDK can store: a pydantic model, a dataclass, a `datetime`, a `Decimal`, or plain JSON values. Sets are refused, because their order differs between processes. NaN and the infinities are refused, because JSON has no form for them.
- **Identity** values, such as action arguments, tool arguments, step arguments, model messages and approval material, are hashed. A pydantic or dataclass field equal to its declared default is left out of the hash, so adding a defaulted field changes no identity.
- A **`Pending[T]`** is something a body awaits for a `T`. See [Pending](ctx.md#pending).
- Terms such as case, run, effect, business key, issue, accepted and sealed are defined in the [glossary](../concepts/glossary.md).
