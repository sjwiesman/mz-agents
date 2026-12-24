# Check the embedded workers

[check.py](check.py) runs the Python and the Java worker as separate processes, first against a recorded trace and then against Materialize and DDIR. Run it from the repository root:

```sh
cargo build --workspace --release --manifest-path sdk-core/Cargo.toml
eval "$(bash scripts/build_ddir.sh --release)"
uv run --locked python -m tests.conformance.embedded.check
```

The live stage needs Materialize at `$MZ_URL`, by default `localhost:16875`. It fails if Materialize is missing. Do not run another database test at the same time. Workers replay the trace concurrently and take turns in the live stage.

| Command | Runs |
| --- | --- |
| `… check python` | Both stages for one worker |
| `… check --stage recorded` | Only the trace, which needs no database |
| `… check reference` | Both stages for the [async Python SDK](reference.py) with its installed extension |

## What it checks

- **Recorded.** A scripted server sends the runtime's frames of `nested call and repeat` from [traces.py](../../protocol/traces.py). The worker has to open one connection and send exactly the worker's frames, compared as messages. The artifact also declares `ship` and `book`, which the trace never uses.
- **Live.** Each worker gets a scratch database, a runtime and the prebuilt artifact of [reference.py](reference.py). An order in a zone with price 4 has the total 8, and an order in a zone without a rate has 0. After the price changes to 5, the first total becomes 10. The check then interrupts the runtime, so a `KeyboardInterrupt` traceback from the runtime is expected.

## Share one application between two languages

[mixed.py](mixed.py) runs the shipping application with a Python and a Java worker at the same time. It needs the same setup, and the built artifact:

```sh
uv run --locked python -m tests.conformance.embedded.mixed sdk-java/build/tests/shipping.pb
uv run --locked python -m tests.conformance.embedded.mixed --async-python sdk-java/build/tests/shipping.pb
```

The first command uses the synchronous Python example. The second uses [the async Python SDK](async_shipping.py) and compares its independently built artifact with Java’s before starting a worker.

Both workers connect to a relay in the check. The relay requires equal hellos, sends every reply to the worker that has the assignment, and records who did what.

| Scenario | Connections to the runtime | Who does the work |
| --- | --- | --- |
| `python then java` | One | Python runs `ship` until it suspends. Java applies `book` and runs `ship` again |
| `java then python` | One | The reverse |
| `two slots` | One for each worker | The runtime decides. Two orders arrive together, and each worker has to start one |

A separate lookup check shares a carrier log between the workers. Each asks about the other worker’s operation before and after the write. Both must discover the booking without repeating it.

Each live scenario checks the outputs, one operation for each order, the boxes charged to the pool, and that the carrier of the assigned worker logged each operation ID exactly once.

The workers are `sdk-core/python/ship.sh` and `sdk-java/ship.sh`. They take `<artifact-path> <websocket-address> <log-path>`. Their carrier returns `truck-` and the key of the request, and appends the operation ID and a newline to the log for each booking. The rest of the contract is the one below. The address ends in the name of the worker, and the worker has to keep that path.

## What a worker command does

The check starts `sdk-core/python/run.sh` and `sdk-java/run.sh` from the repository root with two arguments, `<artifact-path> <websocket-address>`. The files must be executable. A worker

- opens one connection and serves both `total` and `price`
- exits with status 0 when the server closes with 1000 or 1001. The runtime sends 1001 when it shuts down
- exits with another status after any other close or a fatal error

A worker has 120 seconds to start, because its first run can compile host code. The recorded exchange, a changed output and the exit after a shutdown have 30 seconds each. The check kills the process group of the worker and drops the database when it passes, fails or is interrupted.

Run `uv run --locked python -m tests.conformance.embedded.paired` after building both SDKs.
Each SDK exports its own reminders application. The check compares the artifacts, starts both
workers, suspends on a deadline in one, and replays in the other. It checks the pinned time and
compares each worker's decision and pool request with the expected wire frames. This check uses
a scripted peer and needs no database.

The paired check also covers reversible holds, loop ranges, saga replay after a missing answer,
a refusal, an unknown outcome, and an agent whose model requests go to the opposite worker.
It compares all facts, including the proposed action and target.

Run `uv run --locked python -m tests.conformance.embedded.live_plans` with the same DDIR setup
as `mixed`. This time the runtime assigns the operations and the test relay switches languages
after every assignment. The returns example must pick, refuse to ship and compensate exactly
once. The advice example must ask the model twice and leave the operation history empty.
