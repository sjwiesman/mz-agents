# Check the embedded workers

These checks start workers in different languages as separate processes. Some play the runtime with scripted frames. The live ones use Materialize and DDIR.

| Check | Workers | Needs a database | Covers |
| --- | --- | --- | --- |
| [check](check.py) | Any one | For `--stage live` | A read, a nested call and a changed price |
| [mixed](mixed.py) | Any two | Yes | One shipping application, with lookups across workers |
| [faults](faults.py) | Any, one at a time | Yes | Workers that are killed or frozen before, during and after a call |
| [neighbors](neighbors.py) | Eight in Python | No | How much [one bad worker](../../../docs/sdk-measurements.md#one-bad-worker-in-a-process) slows the others in its process. It measures and checks nothing |
| [paired](paired.py) | Python and Java | No | Timers, decisions, holds, loops, sagas and an agent called from a workflow |
| [providers](providers.py) | Python and Java | No | Observables, updates, usage, allocations, and rules over live fields |
| [live_plans](live_plans.py) | Python and Java | Yes | A saga with a loop, and an agent that proposes |
| [live_providers](live_providers.py) | Python and Java | Yes | The `providers` application through a create, an edit and a delete |
| [agent_workflow](agent_workflow.py) | Python and Java | Yes | An agent over a view that holds an allocation |
| [typescript_inventory](typescript_inventory.py) | TypeScript, from the packed npm package | Yes | A hold that is created, updated and undone |

"Python" is the async SDK [`mz_workflows`](../../../src/mz_workflows/). The [TypeScript SDK](../../../sdk-typescript/README.md) is the worker named `wasm` in `check` and `mixed`. In the checks from `paired` to `agent_workflow` it [can replace Java](#compare-the-sdks).

## Set up

Run everything from the repository root. The Java worker needs JDK 27 and Maven. The [Java build](../../../sdk-java/README.md#test-the-sdk) fetches the matching Protobuf compiler.

```sh
cargo build --workspace --release --manifest-path sdk-core/Cargo.toml
sdk-java/test.sh
eval "$(bash scripts/build_ddir.sh --release)"
```

The TypeScript workers need Node 24.2 or later and the Wasm module. `npm test` also compiles the examples that the checks run.

```sh
rustup target add wasm32-unknown-unknown
cargo build --manifest-path sdk-core/Cargo.toml --locked --release --target wasm32-unknown-unknown
npm ci --prefix sdk-typescript --ignore-scripts
npm test --prefix sdk-typescript
```

The live checks need Materialize at `$MZ_URL`, by default `localhost:16875`. They fail if it is missing. Do not run another database test at the same time.

## Check one worker

```sh
uv run --locked python -m tests.conformance.embedded.check
uv run --locked python -m tests.conformance.embedded.check wasm
uv run --locked python -m tests.conformance.embedded.check --stage recorded python java wasm
```

Without a name it runs `python` and `java`. The Python worker is [traces.py](traces.py). Without `--stage` both stages run. Workers replay the trace concurrently and take turns in the live stage.

- **Recorded.** A scripted server sends the runtime's frames of `nested call and repeat` and `missing row` from [tests/protocol/traces.py](../../protocol/traces.py). The worker has to open one connection and send exactly the worker's frames, compared as messages. The artifact also declares `ship` and `book`, which neither trace uses.
- **Live.** Each worker gets a scratch database, a runtime and the prebuilt artifact of [pricing](../../../examples/workflows/pricing/app.py). An order in a zone with price 4 has the total 8, and an order in a zone without a rate has 0. After the price changes to 5, the first total becomes 10. The check then interrupts the runtime, so a `KeyboardInterrupt` traceback from the runtime is expected.

## Share one application between two languages

`mixed` runs the shipping application with two workers at the same time. Each language declares the application on its own, and all of them build the same artifact. `sdk-java/test.sh` writes the one used here.

```sh
uv run --locked python -m tests.conformance.embedded.mixed sdk-java/build/tests/shipping.pb
uv run --locked python -m tests.conformance.embedded.mixed --workers java wasm sdk-java/build/tests/shipping.pb
uv run --locked python -m tests.conformance.embedded.mixed --workers python wasm sdk-java/build/tests/shipping.pb
```

The default workers are `python` and `java`. If one of the two is `python`, the check first compares the artifact of [shipping](../../../examples/workflows/shipping/app.py) with the given one. To export the Python artifact on its own, run

```sh
uv run --locked mz-workflows-sdk build examples.workflows.shipping.app --out <artifact-path>
```

Both workers connect to a relay in the check. The relay requires hellos that name the same artifact, sends every reply to the worker that has the assignment, and records who did what. For Python and Java the scenarios are

| Scenario | Connections to the runtime | Who does the work |
| --- | --- | --- |
| `python then java` | One | Python runs `ship` until it suspends. Java applies `book` and runs `ship` again |
| `java then python` | One | The reverse |
| `python waits for java` | One | The rates come late. Python reports that `quote` needs one. After the rates arrive, Java answers `quote`, runs `ship` until it suspends, applies `book` and runs `ship` again |
| `java waits for python` | One | The reverse |
| `two slots` | One for each worker | The runtime decides. Two orders arrive together, and each worker has to start one |

A separate lookup check shares a carrier log between the workers. Each asks about the other worker’s operation before and after the write. Both must discover the booking without repeating it.

Each live scenario checks the outputs, one operation for each order, the boxes charged to the pool, and that the carrier of the assigned worker logged each operation ID exactly once.

## Kill, freeze and stop workers

```sh
uv run --locked python -m tests.conformance.embedded.faults sdk-java/build/tests/shipping.pb
uv run --locked python -m tests.conformance.embedded.faults sdk-java/build/tests/shipping.pb --workers python
```

Five orders meet one `SIGKILL` or `SIGSTOP` each, while other workers of the same language go on. A relay reads the frames, so each signal arrives at a known moment. One worker also gets a SIGTERM just as its call to the carrier arrives. It has to make the call, report the receipt and end with status 0. The frozen workers continue at the end and send what they had to say. Then every order has one output, the carrier has seen no order twice, the pool is charged once for each, and `mw.failures` is empty. One call cannot be decided by a lookup. It has to stay unknown until the check settles it by hand. At last the journal is replayed, and has to give every frame that the workers got.

It takes a minute or two for each language, because the runtime waits 30 seconds for a silent worker. The [simulator](../../../docs/simulation.md) tries many more moments, but only with Python workers in its own process.

## Compare the SDKs

Each SDK exports its own version of an application, and the check requires equal bytes before it connects the workers. The Python versions for `paired` and `live_plans` are in [the workflow and agent examples](../../../examples/README.md), and the other checks have their own. The Java versions are in [the shipping examples](../../../sdk-java/example/shipping/).

```sh
uv run --locked python -m tests.conformance.embedded.paired
uv run --locked python -m tests.conformance.embedded.providers
uv run --locked python -m tests.conformance.embedded.live_plans
uv run --locked python -m tests.conformance.embedded.live_providers
uv run --locked python -m tests.conformance.embedded.agent_workflow
```

The second worker is Java by default. Set `MZ_SECOND_SDK=typescript` to run any of these checks with the [TypeScript examples](../../../sdk-typescript/examples/) instead. They have the names of the Java classes in lower case.

```sh
MZ_SECOND_SDK=typescript uv run --locked python -m tests.conformance.embedded.paired
```

- **`paired`** suspends on a deadline in one worker and replays in the other. It checks the pinned time and compares decisions and pool requests with the expected frames. It also covers reversible holds, loop ranges, saga replay after a missing answer, a refusal, an unknown outcome, and an agent whose model requests go to the opposite worker. It compares all facts, including the proposed action and target.
- **`providers`** writes out the rules and outcomes it expects, so a mistake that both SDKs share cannot pass. One worker books, the other changes the booking and the first one ends it. It also covers a refusal, a retryable failure and an unexpected exception, whose text has to stay in the worker.
- **`live_plans`** lets the runtime assign the work, and the relay switches languages after every assignment. The returns example must pick, refuse to ship and compensate exactly once. The advice example must ask the model twice and leave the operation history empty.
- **`live_providers`** checks outputs, balances, counters and the operation history after each change to a request. The relay switches languages as above, and a second run starts with the other language.
- **`agent_workflow`** checks that both workers get model calls and workflow runs. The reported tokens have to replace the estimates, and deleting the row has to release the dock. The model is scripted.

## Check the npm package

```sh
bash sdk-typescript/consumer/check.sh
```

The script packs the TypeScript SDK, installs it in a project outside the repository and compiles a strict consumer against it. The consumer builds an artifact and serves it while `typescript_inventory` creates, changes and deletes an order. Run `npm test` first, because the script packs what that built. It also needs the setup of the live checks, and npm downloads the dependencies of the consumer.

## What a worker command does

`check` starts `python -m tests.conformance.embedded.traces`, `sdk-java/run.sh` or `node sdk-typescript/build/examples/traces.js` from the repository root with two arguments, `<artifact-path> <websocket-address>`. A script must be executable. A worker

- opens one connection and serves both `total` and `price`
- exits with status 0 when the server closes with 1000 or 1001. The runtime sends 1001 when it shuts down
- exits with another status after any other close or a fatal error

`mixed` starts `python -m examples.workflows.shipping.worker`, `sdk-java/ship.sh` or `node sdk-typescript/build/examples/shipping.js`. They take a third argument, `<log-path>`. Their carrier returns `truck-` and the key of the request, and appends the operation ID and a newline to the log for each booking. The address ends in the name of the worker, and the worker has to keep that path. The rest of the contract is the same.

A worker has 120 seconds to start, because its first run can compile host code. The recorded exchange, a changed output and the exit after a shutdown have 30 seconds each. The check kills the process group of the worker and drops the database when it passes, fails or is interrupted.

To check a new language, add its two commands to `WORKERS` in [check.py](check.py) and [mixed.py](mixed.py).
