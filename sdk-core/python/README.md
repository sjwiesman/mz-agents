# Python host

A worker host on the [Rust core](../README.md). It covers workflows and computes that read, call, sleep and commit actions, decisions, and the policies and handlers that these need. The [Python SDK](../../src/mz_workflows/) uses this package’s native session, protocol and planning modules behind its async API. The synchronous examples here exercise the same core with declarations that match the Java examples.

From the repository root:

```sh
(cd sdk-core && cargo build -p mz-sdk-python --release)
sdk-core/python/run.sh <artifact-path> <websocket-address>
sdk-core/python/ship.sh <artifact-path> <websocket-address> <log-path>
uv run --locked pytest -q sdk-core/python/tests
```

[run.sh](run.sh) serves [pricing.py](example/pricing.py). [ship.sh](ship.sh) serves [shipping_worker.py](example/shipping_worker.py), which adds the operation ID of each booking to the log. Each exits with 0 after the server closes with 1000 or 1001, and with another status after anything else. [stage.py](stage.py) assembles the importable package in `sdk-core/target/python`, which has to be on `PYTHONPATH`. For normal development, `uv sync --locked` at the repository root builds the native extension directly. Run `scripts/check_wheels.sh` to test installed packages. After changing a host schema, run `uv run --locked python sdk-core/python/stage.py generate` to refresh the generated modules.

## Export declarations

[Shipping](example/shipping.py) uses immutable definitions. After building the extension, run `sdk-core/python/export.sh /tmp/shipping.pb` to export the artifact and print its fingerprint. Rust checks the portable declarations. The [cross-language check](../README.md#compare-artifacts-between-languages) compares the result with the Java export.

## Write callbacks

A callback is a plain function. Pydantic checks its arguments and result against the annotations.

- `ctx.read` returns a row or `None`. `ctx.call` runs a compute, or returns the answer that the job already has.
- `ctx.freeze` runs a compute once and keeps its first answer to those arguments. A compute that commits cannot be frozen.
- `ctx.read_at()` is the time of the run in UTC. `ctx.sleep_until(when)` goes on once that time has come, and otherwise ends the run. A later one starts from the top. Use these and not the clock of the machine.
- A callback has to stop when a row it needs is blocked. Its `finally` blocks run, and a later job starts it from the top.
- An exception that leaves a callback ends the session, and `serve` raises it. The callers unwind and cannot catch it.
- `RequestRejected` means that the request was not allowed. The callback can catch it and go on.

## Bind an action

A workflow asks for an action with `ctx.commit`, and a worker calls the service later in a job of its own.

```python
truck = ctx.commit(BOOK, order).await_result()

worker.action(BOOK, apply=book, lookup=find, rules=lambda order: [TRUCKS.take("all", order.boxes)])
```

- `await_result` returns the receipt. If there is none yet, the run ends and a later one starts from the top.
- `ctx.await_all([first, second])` waits for several requests at once and returns their receipts in order. Commit them all first. A refusal of one does not undo the others.
- `EffectRefused` means that nothing happened. The workflow catches it and returns another result.
- `EffectUnknown` means that nobody knows. If it leaves the workflow, the workflow pauses until the outcome is known. `except Exception` around `await_result` would treat both alike.
- `apply` and `lookup` get an `ActionContext`. Send its `id` to the service as the idempotency key. They raise the same two exceptions. Any other exception, a timeout or an invalid receipt after `apply` leaves the outcome unknown.
- A handler runs in a thread, which Python cannot stop. After the timeout it can still finish, but its result does not count.
- `rules` returns what a target takes from the pools in `limited_by`. An exception in it ends the session.

[actions.py](mz_sdk_python/actions.py) runs the policy and the handlers.

## Bind a decision

A decision settles each row of a view once. The declaration holds no code, and a worker binds a function and the rules to it.

```python
CLAIM = Decision("claim", REQUESTS, str, reads=(VOTES,), limited_by=(SEATS,), wait=True)


@worker.decision(CLAIM, rules=lambda request: [SEATS.take(request.hall, 1)])
def claim(ctx: ReadContext, request: Request) -> Proposal[str]:
    return Proposal("won", otherwise="lost", deadline=request.starts_at)
```

- `ReadContext` only reads views and other decisions. `ctx.read(CLAIM, key)` returns a result, or `None` if there is none yet.
- A decision without rules or a review returns its plain result.
- With rules, a `Proposal` needs `otherwise`, the result if they refuse. With `wait=True` a decision waits for room in a pool, until `deadline` if there is one. Without it a pool that is short refuses at once.
- `review=Review(VOTES, accept="approved", release={"rejected": "no"})` waits for a row whose `outcome` is one of these labels. The view has to be in `reads`. A `timeout` needs a result for `"expired"`.
- The core checks the proposal. One that does not fit the declaration ends the session with `RequestRejected`.

[decisions.py](mz_sdk_python/decisions.py) runs the function and its policy.

## The stack

[worker.py](mz_sdk_python/worker.py) runs a nested callback on top of its caller on the Python stack. No call into Rust is active while a callback runs.

## Running the examples

`launch.sh returns /tmp/returns.pb` exports the application. Add a WebSocket address as
a second argument after the path to serve the artifact. Use the same commands with the other
example names and separate artifact paths.

- [holds](example/holds.py) maintains a seat and releases it when the runtime asks.
- [returns](example/returns.py) counts items in a loop and uses a saga to reverse a pick when shipping fails.
- [advice](example/advice.py) calls an agent from a workflow. Its tool proposes a refund. The
  model is scripted and the proposal never issues a write.
- [support](example/support.py) starts an agent from a view and grants each tool only the
  reads and writes it needs.

The host executes one callback at a time. [Planning events](../proto/README.md#loops-sagas-and-agents)
return the next operation and the state needed to resume it.
