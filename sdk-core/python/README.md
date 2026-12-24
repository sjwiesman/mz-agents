# Python host

A worker host on the [Rust core](../README.md). It covers functions that read views, call computes and commit actions, and the policies and handlers of those actions. The Python SDK in `src/mz_workflows` does not use it.

From the repository root:

```sh
(cd sdk-core && cargo build -p mz-sdk-python --release)
sdk-core/python/run.sh <artifact-path> <websocket-address>
sdk-core/python/ship.sh <artifact-path> <websocket-address> <log-path>
uv run --locked pytest -q sdk-core/python/tests
```

[run.sh](run.sh) serves [pricing.py](example/pricing.py). [ship.sh](ship.sh) serves [shipping_worker.py](example/shipping_worker.py), which adds the operation ID of each booking to the log. Each exits with 0 after the server closes with 1000 or 1001, and with another status after anything else. [stage.py](stage.py) assembles the importable package in `sdk-core/target/python`, which has to be on `PYTHONPATH`. To make a wheel, run `stage.py` and then `maturin build --release` in this directory.

## Export declarations

[Shipping](example/shipping.py) uses immutable definitions. After building the extension, run `sdk-core/python/export.sh /tmp/shipping.pb` to export the artifact and print its fingerprint. Rust checks the portable declarations. The [cross-language check](../README.md#build-an-application) compares the result with the Java export.

## Write callbacks

A callback is a plain function. Pydantic checks its arguments and result against the annotations.

- `ctx.read` returns a row or `None`. `ctx.call` runs a compute, or returns the answer that the job already has.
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
- `EffectRefused` means that nothing happened. The workflow catches it and returns another result.
- `EffectUnknown` means that nobody knows. If it leaves the workflow, the workflow pauses until the outcome is known. `except Exception` around `await_result` would treat both alike.
- `apply` and `lookup` get an `ActionContext`. Send its `id` to the service as the idempotency key. They raise the same two exceptions. Any other exception, a timeout or an invalid receipt after `apply` leaves the outcome unknown.
- A handler runs in a thread, which Python cannot stop. After the timeout it can still finish, but its result does not count.
- `rules` returns what a target takes from the pools in `limited_by`. An exception in it ends the session.

[actions.py](mz_sdk_python/actions.py) runs the policy and the handlers.

## The stack

[worker.py](mz_sdk_python/worker.py) runs a nested callback on top of its caller on the Python stack. No call into Rust is active while a callback runs.
