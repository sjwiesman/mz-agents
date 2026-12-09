# Endpoint

This page is the reference for `Endpoint`, which lists one code version of your workflows, actions and observables, and for `serve`, which connects a worker serving it to the runtime. For how to change code under waiting cases, see [The endpoint and code versions](../programming/endpoint-and-versions.md). Deploying and running are covered in [Operations](../operations/index.md).

## `Endpoint`

```python
class Endpoint:
    def __init__(
        self,
        workflows: Sequence[Workflow],
        *,
        actions: Sequence[Action] = (),
        observables: Sequence[Observable] = (),
        views: Sequence[View] = (),
        code_version: str,
    ) -> None
```

The workflows, actions, observables and views one code version serves.

| Parameter | Meaning |
|---|---|
| `workflows` | The workflows to serve |
| `actions` | Every action a workflow declares effects of, including every `undo=` and `update=` action |
| `observables` | Every observable a workflow calls |
| `views` | Every view a workflow reads. Case relations are added from `Workflow(cases=)` |
| `code_version` | Names this version of the code. Every run records it, and a worker refuses work for any other version. Change it whenever workflow behavior changes |

The endpoint also serves the workflows the SDK derives from the declarations: `hold:<action>` for each `@action.hold_while`, and `undo:<action>` for each action with `undo=`.

The manifest also carries `build`, which identifies the code itself, bodies included: `$MZ_WORKFLOWS_BUILD` when set, for example a git SHA or an image digest, and otherwise a digest of the source files of the top-level package of the module that constructs the `Endpoint`. The runtime admits a worker only when its manifest, build included, is deployed, so a changed body needs a deploy even under the same `code_version`.

**Raises** `UsageError` at construction if a workflow does not have exactly one `@wf.run` body, two views key one relation differently, an action's `undo=` or `update=` is not served, two workflows share a name, or an annotation cannot be resolved.

```python
ENDPOINT = Endpoint(
    [wf, fraud_review],
    actions=[refund, reverse, reship, send_email],
    observables=[track],
    views=[tickets, orders, payments, policy, signals],
    code_version="refunds-3",
)
```

### Methods

| Method | Returns |
|---|---|
| `manifest()` | The `Manifest` the engine is deployed from and a worker presents to the runtime: the declarations, `code_version` and `build` |
| `build()` | What identifies this build of the code |
| `workflow(name)` | The served `Workflow` of that name, derived ones included, or `None` |
| `action(name)` | The served `Action` of that name, or `None` |
| `observable(name)` | The served `Observable` of that name, or `None` |

## `serve`

```python
def serve(
    endpoint: Endpoint,
    *,
    runtime: str,
    token: str | None = None,
    insecure: bool = False,
    capacity: Capacity = Capacity(),
) -> None
```

Connects a worker serving `endpoint` to the runtime and serves until interrupted. The CLI command `mz-workflows serve module:ENDPOINT --runtime URL` does the same, see [Operations](../operations/index.md).

| Parameter | Meaning |
|---|---|
| `runtime` | Where the runtime listens: `ws://host:port` or `wss://host:port` |
| `token` | The runtime's bearer token. Defaults to `$MZ_WORKFLOWS_TOKEN` |
| `insecure` | Allow `ws://` to a host that is not loopback, and do not verify a `wss://` certificate |
| `capacity` | The most items of each kind the worker takes at once |

The worker dials the runtime and keeps one connection open, so it needs no inbound port. When the connection is refused or lost, it connects again after a backoff that doubles up to 30 seconds. `SIGTERM` drains: the worker answers the work it has, then returns. A body still running long after its deadline cannot be stopped, so the worker then ends the process for a supervisor to restart it.

**Raises** `ValueError` for a `runtime` that is not a `ws://` or `wss://` URL, and for `ws://` to a host that is not loopback unless `insecure`.

```python
from mz_workflows import serve

from app import ENDPOINT

serve(ENDPOINT, runtime="ws://127.0.0.1:8766")
```

Construct the `Endpoint` in an importable module, as here, and not in the script that calls `serve`. The default `build` is computed from the module that constructs the `Endpoint`, so an endpoint built in the script you run has another build than the same file deployed as `app:ENDPOINT`, and its worker is refused as not deployed. Setting `$MZ_WORKFLOWS_BUILD` in both places avoids this too.

### `Capacity`

```python
@dataclass(frozen=True)
class Capacity:
    invoke: int = 64
    observe: int = 48
    act: int = 16
```

The most invocations, observations and actions a worker takes at once. The runtime never sends a worker more, and uses less when its own limits are lower. The defaults fit the 64 threads that sync observable and action bodies share.

## What a worker is sent

A worker presents its manifest when it connects, and the runtime admits it only when that manifest is deployed (`mz-workflows deploy`). A worker that is not admitted is told why and keeps connecting again, so a deploy admits it without a restart.

| Item | Purpose |
|---|---|
| `Invoke` | Runs one case's body against the snapshot it carries. The worker asks for a key the snapshot lacks with `Fetch`, and the runtime answers with `Values` |
| `Observe` | Runs an observable body |
| `Act` | Runs an action body and classifies its outcome as `ok`, `retryable`, `permanent` or `unknown` |

A worker refuses, without running it, an item it cannot read, an item that names a workflow, observable or action it does not serve, and an item for another code version. The runtime parks that work and logs an error.

An invocation is a pure function of the code and the snapshot: the same invocation always produces the same answer. Sync observable and action bodies run in a thread pool, so a blocking call does not stall other items.

The protocol version is 2. `docs/protocol.md` in the repository specifies the messages, for writing an SDK in another language.
