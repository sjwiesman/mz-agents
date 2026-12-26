# Python extension

The package `mz-workflows-host` gives Python the [Rust core](../README.md). The [Python SDK](../../src/mz_workflows/) uses it, and applications import only `mz_workflows`. The SDK has the whole Python API: declarations, callbacks, policies, handlers and the async worker.

| Part of `mz_workflows_host` | Contents |
| --- | --- |
| `_native` | The PyO3 extension from [src](src/). It takes and returns bytes. It opens sessions, builds and expands artifacts, plans loops, sagas and agents, and writes canonical values |
| `host_pb2`, `expansion_pb2` | The [host operations](../proto/README.md), generated from `sdk-core/proto` |
| [planning.py](mz_workflows_host/planning.py), [values.py](mz_workflows_host/values.py) | The bridge that passes plans and values to the extension as JSON |

The package depends only on `mz-workflows-contracts` and `protobuf`. It runs no user code and opens no connection.

## Build and test

From the repository root:

```sh
uv sync --locked
uv run --locked pytest -q sdk-core/python/tests
```

`uv sync` builds and installs the extension, and builds it again after a change to the Rust code or its schemas. After changing a schema, also run `scripts/gen_proto.sh` to refresh the generated Python modules. Run `scripts/check_wheels.sh` to test the installed packages.

The [embedded checks](../../tests/conformance/embedded/README.md) run the Python SDK beside the Java and TypeScript SDKs. The [cross-language check](../README.md#compare-artifacts-between-languages) compares the artifacts that they export.
