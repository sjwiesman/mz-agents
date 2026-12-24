# Temporary scalar queries for wait groups

The [runtime](../packages/runtime/src/mz_workflows_runtime/waits.py) resolves groups of two or more members in a short-lived DDIR program at the assignment pin. The workflow program stays live. No additional Materialize progress, second timestamp coordinate or DDIR changes are required.

A single member uses two concurrent keyed peeks, one per visibility scope. For larger groups the join keeps the entire disclosure decision in DDIR. At two members this cost about 0.9 ms more than the previous loop in the original benchmark. The larger groups benefit from importing the receipt arrangement once.

## How the query works

1. Give each active slot one reusable program name. Load the same [fixed DDP](../packages/runtime/src/mz_workflows_runtime/ddp/waits.ddp) with `receipts=mw::receipts`. The [server](../vendor/differential-dataflow/interactive/src/server/install.rs) imports the existing arrangement. Application data only appears in feed rows.
2. Feed trusted receipt keys by position at the assignment pin. Close the temporary input with `seal … []`. The [query](../packages/runtime/src/mz_workflows_runtime/waits.py) peeks the result at that pin, even when the main engine has already advanced.
3. Join both visibility scopes. Each position must match at most once. A conflicting match fails the request even if another position is missing. Return only missing positions for a partial group. For a complete group return operations, results or refusals and any compensation grantees.
4. Drop the query before reusing the slot's name. Keep the source pin live through cleanup. A lost pin fails the read. The implementation checks that the same name is usable after an error or cancellation.

The [edge-case tests](../tests/ddir/test_waits.py) exercise private and shared answers, repeated positions, an empty refusal, JSON null, simultaneous pins, concurrent source changes, a lost pin, conflicting receipts and cancellation at load, feed, peek or drop. The [settlement test](https://github.com/sjwiesman/mz-agents/blob/c6908f9dd287ba48b75d83e41379b90a432c9355/research/ddir/test_pinned.py) also checks the join against an actual hold before and after settlement.

For a group with a successful commit, a refusal and a missing observation, the query returns only the observation position. The worker receives three empty answers. The relay stages two `hidden` positions and the requested observation. [Validation](../packages/runtime/src/mz_workflows_runtime/ddp/program/validation.ddp) rejects missing or repeated positions, hidden positions without a wait and terminal answers alongside a wait. Finish, delivery and settlement use their existing fences.

## Runtime check

Median lookup time in milliseconds for the bundled query over 10,000 receipts. These seven timed repetitions per method include teardown and the split feed at 4,096 members. Materialize integration tests ran concurrently. The runtime uses the previous loop for a single member and the join for every other row.

| Members | Previous loop | Pipelined peeks | Temporary join |
| ---: | ---: | ---: | ---: |
| 1 | 0.38 | 0.43 | 1.50 |
| 2 | 0.79 | 0.63 | 1.72 |
| 16 | 5.39 | 2.33 | 2.06 |
| 64 | 22.27 | 8.78 | 3.67 |
| 64 with one missing | 22.29 | 9.02 | 3.39 |
| 4,096 | 1,500.47 | 594.60 | 111.30 |

## Prototype lookup latency

Median / p95 milliseconds, one million receipt rows, 31 timed repetitions per method. A member means one distinct question after SDK deduplication.

| Members | Previous loop | Pipelined peeks | Temporary join |
| ---: | ---: | ---: | ---: |
| 1 | 0.38 / 0.45 | 0.43 / 0.49 | 1.50 / 1.64 |
| 4 | 1.47 / 1.69 | 0.84 / 1.06 | 1.66 / 1.80 |
| 8 | 2.99 / 3.38 | 1.38 / 1.52 | 1.87 / 2.13 |
| 16 | 5.77 / 6.36 | 2.39 / 2.51 | 2.11 / 2.55 |
| 32 | 11.57 / 12.26 | 4.52 / 4.82 | 2.63 / 2.89 |
| 64 | 23.22 / 25.29 | 9.00 / 9.41 | 3.57 / 3.75 |
| 256 | 92.58 / 97.24 | 36.59 / 37.65 | 9.14 / 9.60 |

- At 64 members, growing the index from 256 to 10,000, 100,000 and 1,000,000 entries gave temporary medians of 3.53, 3.56, 3.62 and 3.57 ms. One missing member at a million rows gave 3.31 ms. Loading cost about 1.1 ms, feeding 0.9 ms, reading and decoding 1.5 ms and dropping 0.1 ms for a ready group.
- At 10,000 entries, a finer sweep found the first median win over the loop at five members and over pipelining at 16 among the tested sizes. At the runtime limit of 4,096 members the loop took 1,419 ms, pipelining 580 ms and the temporary query 119 ms. That limit check used five timed trials.
- Four simultaneous clients each using a separate program name completed about 427 groups/s versus 103 with pipelining. Both runs used 4,000 groups of 64 members, 10,000 receipts and one replacement per 100 groups. Window p95s ranged from 9.18 to 9.87 ms and 35.77 to 44.81 ms respectively. Clients share a single DDIR server.

### Retained history matters

With 10,000 live receipts and a retained pin at 10, we replaced one row at 1,000 successive timestamps. For a group of 16 at the latest pin the loop grew from 6.07 to 40.14 ms, pipelining from 2.40 to 35.01 ms and the join from 2.12 to 3.30 ms. The join at the oldest pin took 3.28 ms. After trimming through the latest pin the three medians returned to 6.30, 2.76 and 2.13 ms.

An [import](../vendor/differential-dataflow/differential-dataflow/src/operators/arrange/agent.rs) queues the trace's existing spans. Each [keyed peek](../vendor/differential-dataflow/interactive/src/server/read.rs) also creates a dataflow and imports the trace. The loop and pipeline both pay for two such reads per member. A temporary group pays for one receipt import and one result read.

## Memory and teardown

The runtime reuses one program name per worker slot. A successful drop releases the query's operators, exports and import holds. Since [upstream #1147](https://github.com/TimelyDataflow/differential-dataflow/pull/1147), the server also removes the program's input metadata and cleans up importer counts. A failed load leaves the installed program's input shapes intact.

The measurements below used the earlier server at `cb821b30`, which kept a catalog entry for each distinct name after drop. They describe the original motivation for name reuse. The cost of fresh names on the upgraded server has not been measured here.

Server resident memory in MiB for groups of four over 256 rows. One receipt changes every 100 queries. Halfway through each run the oldest snapshot is released, then the floor follows the latest cut.

| Program names | Start | 10k | 25k | 30k | 40k | 50k |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| New name each time | 39.6 | 53.1 | 68.1 | 73.5 | 78.0 | 83.1 |
| One reusable name | 39.5 | 45.5 | 48.3 | 48.7 | 48.8 | 48.8 |

With a completely stationary producer the reusable name still grew from 40.0 to 42.7 MiB over 30,000 queries. Pipelined reads grew from 39.9 to 59.9 MiB over the same count. A [trace reader](../vendor/differential-dataflow/differential-dataflow/src/operators/arrange/agent.rs) registers a weak queue reference. The [writer](../vendor/differential-dataflow/differential-dataflow/src/operators/arrange/writer.rs) removes dead references when inserting a span, including an empty advance. With an empty advance every 100 groups the two runs ended at 44.7 and 44.8 MiB, within 0.6 MiB of their samples at 20,000. With an empty advance every 10,000 groups the temporary program used 40.8 MiB at 10,000 and 41.8 MiB at 40,000. This is consistent with weak references being recycled as the producer advances. These advances are benchmark controls. The runtime must never invent a source timestamp for cleanup. RSS alone cannot identify live allocations or prove a memory bound.

## Method and reproduction

Local arm64 macOS, release DDIR, default single DDIR worker, repository revision `84b1f8ed`. The original measurements used the [prototype](https://github.com/sjwiesman/mz-agents/tree/a8ae4cb5/research/ddir). The [driver](https://github.com/sjwiesman/mz-agents/blob/c6908f9dd287ba48b75d83e41379b90a432c9355/research/ddir/ephemeral.py) now calls the bundled runtime query. It injects synthetic rows into the receipt output of the workflow program. Each benchmark server starts fresh per cardinality. Keys and operation IDs are 64-character hex strings with short JSON payloads and shared commit visibility. Each timed comparison uses identical randomly sampled keys, shuffled method order and two warmups. The loop calls the production receipt helper, which looks up both scopes concurrently. The pipeline allows 32 members at a time. Timing includes Python serialization, local communication, result decoding and query teardown. Staging, Materialize, sockets to application workers and provider execution are outside the measurements.

The [latency data](https://github.com/sjwiesman/mz-agents/blob/c6908f9dd287ba48b75d83e41379b90a432c9355/research/ddir/ephemeral-latency.csv) contains the medians and nearest-rank p95s. The [memory data](https://github.com/sjwiesman/mz-agents/blob/c6908f9dd287ba48b75d83e41379b90a432c9355/research/ddir/ephemeral-memory.csv) records server RSS at window boundaries and window-level latency and throughput. RSS includes the producer and allocator high-water effects. It excludes Python. The million-row seed alone left roughly 6.1 GiB resident. Some benchmark processes ran concurrently. Treat small differences as machine-specific.

The experiments live at [`c6908f9`](https://github.com/sjwiesman/mz-agents/tree/c6908f9dd287ba48b75d83e41379b90a432c9355/research/ddir). Check out that commit to run them. Run from the project root with the release binary selected. Memory measurement uses `pgrep` and `ps` on the script's own child.

```sh
scripts/build_ddir.sh --release
export MZ_WORKFLOWS_DDIR_SERVER="$PWD/vendor/differential-dataflow/target/release/ddir_server"
uv run pytest -q tests/ddir/test_waits.py research/ddir/test_pinned.py
uv run python -m research.ddir.ephemeral --rows 10000 --sizes 1 2 16 64 4096 --repeats 7
uv run python -m research.ddir.ephemeral --rows 256 10000 100000 1000000 --sizes 1 4 8 16 32 64 256
uv run python -m research.ddir.ephemeral --rows 10000 --sizes 2 3 4 5 6 8 12 16 24 32 --repeats 61
uv run python -m research.ddir.ephemeral --rows 10000 --sizes 4096 --repeats 5
uv run python -m research.ddir.ephemeral --rows 10000 --sizes 1 16 --history
for method in fresh temporary
do
  uv run python -m research.ddir.ephemeral --rows 256 --churn 50000 --method "$method" --progress changes
done
for method in temporary pipeline32
do
  uv run python -m research.ddir.ephemeral --rows 10000 --churn 4000 --members 64 --concurrency 4 --method "$method" --progress changes
  for progress in idle empty
  do
    uv run python -m research.ddir.ephemeral --rows 256 --churn 30000 --method "$method" --progress "$progress"
  done
done
uv run python -m research.ddir.ephemeral --rows 256 --churn 50000 --method fresh
uv run python -m research.ddir.ephemeral --rows 256 --churn 40000 --progress bursts
```
