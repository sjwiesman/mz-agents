# Binding overhead

This benchmark runs one job through the Rust core directly, the PyO3 extension, a small `ctypes` client of the C ABI, and the Java adapter over the Foreign Function and Memory API. It shows what each language boundary adds to the same work.

From the repository root, with JDK 27, Maven, protoc, Cargo and uv on the path, run

```sh
bash sdk-core/bench/test.sh
```

The script builds the release libraries, the Java SDK and the clients first. It accepts these options.

```sh
# A quick check that every binding still gives the right answers
bash sdk-core/bench/test.sh --warmup 200 --jobs 100 --rounds 1

# Other payloads, with more samples and the medians as JSON
bash sdk-core/bench/test.sh --sizes 16 1024 --jobs 20000 --rounds 5 --json /tmp/bindings.json
```

Close other programs before recording numbers. Keep the printed versions with them.

## The job

The application has one compute, `echo`, which returns its text. [bench.py](bench.py) declares it with the public SDK and writes the artifact, the assignment and the expected answer to a temporary directory. A job has two steps.

| Step | Input | Output |
| --- | --- | --- |
| 1 | The assignment frame | `Run`, with a token and the arguments |
| 2 | `Complete`, with that token and the result | `Idle`, with a batch frame and a finish frame |

Between the steps the host runs a callback that checks its arguments and returns a prepared result. Each host encodes every `Input` and decodes every `Output`. The text is in the arguments and in the result, so it crosses the boundary four times.

Every client compares both frames of every job with the expected bytes, which bench.py writes without asking the core. bench.py also requires all clients to exchange the same number of bytes. A mismatch stops the run.

The clients are [replay.rs](../core/examples/replay.rs), [client.py](client.py) and [Replay.java](Replay.java). They call the adapters below the public SDKs. Greenlets, Pydantic, the threads of the handlers and the network are not part of these numbers.

## The columns

Each round starts a new process for each client. A column is the median over the rounds.

| Column | Meaning |
| --- | --- |
| p50, p95, p99 | Wall time of one measured job. The check of the frames is outside this time. |
| CPU | CPU time of the process for each measured job, including the check of the frames. For Java it includes the compiler and collector threads. |
| +p50, +CPU | The difference to Rust. This is the cost of the boundary and of protobuf in the host language. |
| p50 low, p50 high | The range of p50 over the rounds. A difference smaller than this range is noise. |
| reject | Mean time of a step with an empty input, which the core refuses at once. It is close to the fixed cost of a crossing, and includes the small protobuf messages. |
| calls | Calls into the library for one job, from the code of each adapter. The C ABI has a second call that releases each output. For Rust these are direct calls. |
| open | Opening the session. For Python and Java this includes loading the library. |
| first | The first job of the process. |
| warmup | All jobs before the measured ones. |

Rust has no CPU clock in its standard library. bench.py runs the Rust client again without measured jobs and subtracts its CPU time. With small payloads and few jobs, the variation between two processes is a visible part of that difference, so raise `--jobs` before relying on it.

The adapters copy different amounts. PyO3 and `ctypes` lend the input to the core and copy the output once. The Java adapter copies the input into native memory and copies the output back.

The JVM line has the time from the start of the JVM to `main`, and the garbage collections, compilation and allocation during the measured jobs. If compilation is not close to zero, the JVM is still warming up. Raise `--warmup`. The Python line counts runs of the cyclic collector. Reference counting frees most objects without it.
