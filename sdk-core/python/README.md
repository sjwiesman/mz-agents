# Python host

A worker host on the [Rust core](../README.md). It covers functions that read views, call computes and return a value. The Python SDK in `src/mz_workflows` does not use it.

From the repository root:

```sh
(cd sdk-core && cargo build -p mz-sdk-python --release)
sdk-core/python/run.sh <artifact-path> <websocket-address>
uv run --locked pytest -q sdk-core/python/tests
```

[run.sh](run.sh) serves [pricing.py](example/pricing.py). It exits with 0 after the server closes with 1000 or 1001, and with another status after anything else. [stage.py](stage.py) assembles the importable package in `sdk-core/target/python`, which has to be on `PYTHONPATH`. To make a wheel, run `stage.py` and then `maturin build --release` in this directory.

## Export declarations

[Shipping](example/shipping.py) uses immutable definitions. After building the extension, run `sdk-core/python/export.sh /tmp/shipping.pb` to export the artifact and print its fingerprint. Rust checks the portable declarations. The [cross-language check](../README.md#build-an-application) compares the result with the Java export.

## Write callbacks

A callback is a plain function. Pydantic checks its arguments and result against the annotations.

- `ctx.read` returns a row or `None`. `ctx.call` runs a compute, or returns the answer that the job already has.
- A callback has to stop when a row it needs is blocked. Its `finally` blocks run, and a later job starts it from the top.
- An exception that leaves a callback ends the session, and `serve` raises it. The callers unwind and cannot catch it.
- `RequestRejected` means that the request was not allowed. The callback can catch it and go on.

[worker.py](mz_sdk_python/worker.py) runs a nested callback on top of its caller on the Python stack. No call into Rust is active while a callback runs.
