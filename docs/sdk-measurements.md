# Embedded worker measurements

These are local measurements for the [shared core plan](plans/2026-12-24-rust-sdk-core.md#performance-and-release-gates). They separate replay, the binding itself and a worker over a socket. Repeat the measurements on the same machine before drawing conclusions about a regression.

## Python replay

Run the following in each checkout, using `3021a054` as the Python execution baseline and `37fc5e87` for the Rust-backed SDK.

```sh
uv run --locked python -m scripts.measure_stream --children 128 512 4096 --repeat 20
```

The [benchmark](../scripts/measure_stream.py) records assignments and replays them with recorded answers. It checks the finish and complete consumption of the answers. It includes the simulated transport and excludes database and socket time. One warmup precedes 20 timed runs. The table shows the worker median and nearest-rank p95 in milliseconds. These measurements used an Apple M4 Max running macOS 27.3, CPython 3.13.15, greenlet 3.5.6, protobuf 7.36.2, Pydantic 2.14.3 and Rust 1.98.1 in release mode.

| Workload | Assignments | Facts | Batches | Python median | Rust-backed median | Python p95 | Rust-backed p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Exhaust budget at 129 | 1 | 259 | 130 | 4.28 | 2.67 | 4.41 | 2.72 |
| Complete 128 | 1 | 257 | 129 | 4.27 | 2.61 | 5.35 | 2.78 |
| Complete 512 | 7 | 1,805 | 1,293 | 31.96 | 21.05 | 33.34 | 21.31 |
| Complete 4,096 | 63 | 72,239 | 68,143 | 1,370.23 | 960.37 | 1,549.49 | 974.92 |

Every workload kept the same number of results, gaps, suspensions, facts, batches and bytes in each direction. Median worker time fell 30–39%. All four cleared the proposed throughput and p95 limits on this machine. The first port was slower than the baseline. Profiling showed repeated validation, conversion and dispatch on each nested call. The binding now decodes the transfer once and avoids redundant conversions for plain integers, booleans, strings and fixed tuples of them. [Equivalence tests](../tests/sdk/test_values.py) compare both successes and errors with the general codec. Models, constraints and custom validators still use the general path. Other applications can have a different cost profile.

The separate allocation pass uses Python's `tracemalloc`. It excludes native allocations, so its peak cannot establish an improvement in total memory use.

## Adapter overhead

The [binding benchmark](../sdk-core/bench/README.md) runs an echo job. It checks both output frames on every iteration. All clients have two steps per job, plus two buffer releases for clients of the C ABI. These runs used the same Apple M4 Max and OpenJDK 27.0.1.1. Each cell is the median of three fresh processes. Times are in microseconds per job.

```sh
bash sdk-core/bench/test.sh --sizes 1024 --warmup 100000 --jobs 60000 --rounds 3
bash sdk-core/bench/test.sh --sizes 65536 --warmup 20000 --jobs 20000 --rounds 3
```

| Text | Client | p50 | p95 | p99 | Process CPU | CPU above Rust |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 KiB | Rust | 2.29 | 2.42 | 2.62 | 2.50 | — |
| 1 KiB | PyO3 | 5.21 | 5.38 | 5.71 | 6.28 | 3.77 |
| 1 KiB | Python ctypes | 8.33 | 8.67 | 9.17 | 9.46 | 6.96 |
| 1 KiB | Java FFM | 2.92 | 3.25 | 4.46 | 3.91 | 1.41 |
| 64 KiB | Rust | 36.58 | 37.88 | 39.92 | 39.19 | — |
| 64 KiB | PyO3 | 64.62 | 69.58 | 75.50 | 71.30 | 32.10 |
| 64 KiB | Python ctypes | 69.75 | 73.67 | 79.88 | 76.11 | 36.91 |
| 64 KiB | Java FFM | 81.12 | 95.46 | 103.58 | 88.91 | 49.72 |

PyO3 won both Python comparisons in this run. Java had the lowest median overhead at 1 KiB and the highest at 64 KiB. At 1 KiB, JVM compilation still took 25 ms during the measured window and contributed to process CPU. At 64 KiB, Java allocated about 460 KB per job, with eight garbage collections and no measured compilation. The Rust CPU figure uses a separate control process and is approximate.

**The echo job exceeds the plan’s 20% CPU investigation threshold for every binding.** The job has almost no application work. The measured difference includes language-specific protobuf handling, checking the answers and runtime overhead. It cannot be attributed to the FFI call alone. The empty rejection path took about 0.14–0.15 µs in Rust, 0.85–0.86 µs in PyO3, 2.22 µs in ctypes and 0.29–0.48 µs in Java. This fixed cost explains little of the difference for larger inputs. The 64 KiB job moves 131,124 bytes in and 131,146 out. Start further profiling with the Java copies into and out of native memory and protobuf allocation in both hosts. Retain ownership and cancellation checks in any buffer experiment.

## Worker over WebSockets

Run [the socket harness](../tests/conformance/embedded/bench.py) after building the release libraries. It runs one worker process at a time against a scripted peer on loopback. It compares the worker frames on every exchange.

```sh
uv run --locked python -m tests.conformance.embedded.bench --sessions 1 8 64 --allow-high-concurrency --jobs 6400 --replays 640 --repeat 3
```

The nested trace includes a lookup, a read and a repeated call. The replay trace closes the connection during the lookup or read and measures from cancellation through reconnection and completion. One warmup precedes three measured rounds. The harness writes one JSON record per measured round. CPU seconds cover the whole round. RSS is the worker’s resident memory at the end of the round.

Python runs one asyncio task per session in a single event loop. Java runs one worker process for each session, all in one JVM. Check the peer’s CPU time against wall time before attributing a throughput limit to either worker. A saturated peer can limit both.

## One bad worker in a process

[This benchmark](../tests/conformance/embedded/neighbors.py) gives seven Python workers a tiny job every few milliseconds and an eighth one something worse. It compares eight workers in one process with eight processes of one worker. The engine is a stand-in, and the connection is the real one.

```sh
uv run --locked python -m tests.conformance.embedded.neighbors --seconds 3
```

The table shows how long a tiny job takes, in milliseconds, on a shared Linux machine with four cores of a Xeon at 2.3 GHz and CPython 3.13.18. Two runs with separate processes differed by up to 0.1 ms in the median and 0.4 ms in p95.

| The eighth worker | Eight processes: p50 | p95 | max | One process: p50 | p95 | max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Has nothing to do | 0.5 | 0.8 | 4 | 0.9 | 1.8 | 6 |
| Blocks its thread for 200 ms | 0.5 | 0.9 | 6 | 1.0 | 2.1 | 9 |
| Gets tiny jobs without a pause | 0.4 | 0.8 | 5 | 1.0 | 2.0 | 7 |
| Takes and returns 7 MiB | 0.6 | 2.2 | 28 | 1.3 | 45 | 62 |
| Computes in Python for 200 ms | 0.4 | 0.9 | 7 | 95 | 175 | 195 |

**A worker that blocks or floods costs the others nothing that shows.** Sharing a process costs half a millisecond by itself, because all threads share one interpreter.

**Long frames** first held everybody up: the median was 143 ms and the longest wait 650 ms. The socket compressed each frame, which also stopped the workers in other processes for 250 ms. The SDK core kept the interpreter while it worked through a frame. Now nothing is compressed, and the core lets other threads run during a long step. What is left is Python code that parses and prints 7 MiB of JSON. A smaller send buffer in the kernel would bring p95 from 50 to 36 ms, which is not worth settings that differ between systems.

**A worker that computes** keeps the interpreter for 5 ms at a time, and a tiny job needs it several times. An application can choose a shorter time. `sys.setswitchinterval(0.0005)` brings the median from 78 to 15 ms. Eight threads that all compute were then up to a quarter slower. Use several processes for such work. Java and TypeScript have no such lock.
