# Endpoint

This page is the reference for `Endpoint`, which serves one code version of your workflows, actions and tools to the runtime, and for `serve`. For how to change code under waiting cases, see [The endpoint and code versions](../programming/endpoint-and-versions.md). Deploying and running are covered in [Operations](../operations/index.md).

## `Endpoint`

```python
class Endpoint:
    def __init__(
        self,
        workflows: Sequence[Workflow],
        *,
        actions: Sequence[Action] = (),
        tools: Sequence[Tool] = (),
        views: Sequence[View] = (),
        code_version: str,
        secret: str | None = None,
    ) -> None
```

The workflows, actions, tools and views one code version serves.

| Parameter | Meaning |
|---|---|
| `workflows` | The workflows to serve |
| `actions` | Every action a workflow declares effects of, including every undo action |
| `tools` | Every tool a workflow calls |
| `views` | Every view a workflow reads. Case relations are added from `Workflow(cases=)` |
| `code_version` | Names this build of the code. Every run records it, and the endpoint refuses invocations for any other version. Change it whenever workflow behavior changes |
| `secret` | When set, every request but `/healthz` must carry `Authorization: Bearer <secret>` |

The endpoint also serves the workflows the SDK derives from the declarations: `hold:<action>` for each `@action.hold_while`, `undo:<action>` for each action with `undo=`, and `revisit:<workflow>` for each `@wf.revisit`.

**Raises** `UsageError` at construction if a workflow does not have exactly one `@wf.run` body, two views key one relation differently, an action's `undo=` is not served, two workflows share a name, or an annotation cannot be resolved.

```python
ENDPOINT = Endpoint(
    [wf, fraud_review],
    actions=[refund, reverse, reship, send_email],
    tools=[track],
    views=[tickets, orders, payments, policy, signals],
    code_version="refunds-3",
)
```

### Methods

| Method | Returns |
|---|---|
| `manifest()` | The `Manifest` of declarations the engine is deployed from |
| `app()` | The endpoint as a Starlette ASGI app, to host under a server of your choice |
| `workflow(name)` | The served `Workflow` of that name, derived ones included, or `None` |
| `action(name)` | The served `Action` of that name, or `None` |
| `tool(name)` | The served `Tool` of that name, or `None` |

## `serve`

```python
def serve(endpoint: Endpoint, *, host: str = "127.0.0.1", port: int = 8765) -> None
```

Serves the endpoint over HTTP with uvicorn until interrupted. Binds to localhost by default. Pass `host="0.0.0.0"`, and set a `secret`, to accept connections from a runtime on another machine. The CLI command `mz-agents serve module:ENDPOINT` does the same, see [Operations](../operations/index.md).

```python
if __name__ == "__main__":
    serve(ENDPOINT, port=8765)
```

## Routes

| Route | Purpose |
|---|---|
| `GET /manifest` | The declarations, as JSON |
| `POST /invoke` | Runs one round of one case's body against the snapshot in the request |
| `POST /tool` | Runs a tool body |
| `POST /act` | Runs an action body and classifies its outcome as `ok`, `retryable`, `permanent` or `unknown` |
| `GET /healthz` | Liveness, `{"ok": true}` |

Every route but `/healthz` requires the protocol version header, and the bearer secret when one is set. The protocol version is 1. `docs/protocol.md` in the repository specifies the wire format, for writing an SDK in another language.

| Status | Meaning |
|---|---|
| 400 | The request body is not valid |
| 401 | The bearer secret is missing or wrong |
| 404 | Unknown workflow, tool or action |
| 409 | The request names another code version |
| 426 | The protocol version header is missing or unsupported |

`/invoke` is a pure function of the code and the request: the same request always produces the same response. Sync tool and action bodies run in a worker thread, so a blocking call does not stall other requests.
