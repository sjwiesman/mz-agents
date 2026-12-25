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

The nested trace includes a lookup, a read and a repeated call. The replay trace closes the connection during the lookup or read and measures from cancellation through reconnection and completion. One warmup precedes three measured rounds. The table reports the median of each metric across rounds. CPU seconds cover the whole round. RSS is the worker’s resident memory at the end of the round.

| Trace | Sessions | Host | Jobs/s | p50 ms | p95 ms | p99 ms | CPU s | RSS MiB | Wall s | Peer CPU s |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| nested | 1 | python | 2173.5 | 0.44 | 0.541 | 0.659 | 1.56 | 44.5 | 2.945 | 1.164 |
| nested | 1 | java | 3152.9 | 0.298 | 0.37 | 0.456 | 1.36 | 187.9 | 2.03 | 0.863 |
| nested | 8 | python | 2723.5 | 2.773 | 4.155 | 4.882 | 4.18 | 46.4 | 2.35 | 1.216 |
| nested | 8 | java | 11166.3 | 0.648 | 0.764 | 0.838 | 1.74 | 371.3 | 0.573 | 0.57 |
| nested | 64 | python | 2351.8 | 25.864 | 40.72 | 50.137 | 5.3 | 60.8 | 2.721 | 1.404 |
| nested | 64 | java | 10783.7 | 5.237 | 6.978 | 7.935 | 2.83 | 413.1 | 0.593 | 0.588 |
| replay | 1 | python | 573.1 | 1.46 | 1.968 | 2.283 | 0.7 | 47.0 | 1.117 | 0.457 |
| replay | 1 | java | 753.6 | 1.116 | 1.409 | 2.559 | 1.55 | 229.6 | 0.849 | 0.398 |
| replay | 8 | python | 824.3 | 8.118 | 11.127 | 13.305 | 1.28 | 57.7 | 0.776 | 0.438 |
| replay | 8 | java | 1499.3 | 4.26 | 6.456 | 9.085 | 2.86 | 359.0 | 0.427 | 0.39 |
| replay | 64 | python | 714.7 | 74.307 | 98.795 | 109.38 | 1.61 | 100.7 | 0.895 | 0.49 |
| replay | 64 | java | 1788.8 | 25.815 | 53.854 | 82.45 | 2.86 | 401.7 | 0.358 | 0.313 |

The synchronous Python conformance host uses threads sharing one interpreter lock. The Java worker uses virtual threads in one JVM. The peer itself used almost a full CPU for the Java nested case at 8 and 64 sessions, so these results cannot establish a maximum worker throughput. Builds ran in the background. Treat these as a local starting point for comparison. The harness excludes database scheduling and remote provider latency. No earlier comparable Java run exists to measure a release-to-release regression.
