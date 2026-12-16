# DDIR runtime evaluation

This is the SQL parity baseline at `aca9ba1`. See [the current DDIR measurements](ddir-research.md#measurements) for ranked dispatch and source guards. The general resolver lives in [the reference program](../research/ddir/general.ddp).

The DDIR branch can run the workflow and agent gallery. The most useful simplification is the assignment cut. The dataflow can hand a worker a closed snapshot and keep processing other owners while it runs. Python checks the protocol, moves rows, evaluates application policies and calls providers. The dataflow decides which work is current and which writes survive.

**Recommendation.** Keep this as a separate research runtime. Use it when workers can read each other's results directly and SQL consumers can tolerate mirror lag. Keep the SQL runtime for a query that must see source rows and derived decisions on one timeline. A newer source value can appear beside an older mirrored decision. A binding guard protects an already admitted identity. It cannot give an arbitrary SQL join a cross-engine snapshot.

## What matched

- The [resolver comparison](../scripts/compare_resolver.py) matched 799 ordinary access tickets, including 566 retries, across 100 closed epochs against [the SQL baseline](https://github.com/sjwiesman/mz-agents/tree/a63416b7f4b2678349b2f11915764d234c78bd30). Capacity admission has separate tests.
- Both checkouts passed the scripted freight agent and trading scenarios. The freight agent changes its assignment, ignores an irrelevant change, reuses observations and releases the trailer. Trading freezes a hold, reprices the position, honors approval and expires a later request. The agent uses deterministic provider replies for comparison.
- [Admission tests](../tests/ddir/test_admission.py) exercise the DDIR branch with overlapping pages, a stale input that returns to its original value, gross debit before credit, tied votes and a one-epoch resolution without a worker. [Provider tests](../tests/ddir/test_providers.py) exercise cancellation before and after delivery. These checks cover representative executions. The broader SQL-specific harness stays on the reference branch.

## Time to visible output

The [quote fixture](../scripts/compare_runtime.py) changes a shared rate 20 times for one order and then 20 times for eight orders. Each sample starts before the update and ends when every answer has the expected price in the indexed public SQL view. The client polls at 5 ms intervals. Throughput counts answers divided by total sample time, with the next update waiting for visible results. Cold time includes scratch database creation, installation and the first result.

Local runs used Materialize v26.47.0 with a 25cc quickstart cluster, four WebSocket workers and one DDIR dataflow worker. SQL and DDIR ran sequentially against fresh databases. The DDIR process uses additional CPU and memory outside Materialize. Host load varied and these small samples are sensitive to scheduling. Use the timings as a prototype comparison.

| Measurement | SQL | DDIR release |
| --- | ---: | ---: |
| Cold start | 15.10 s | 3.57 s |
| One order, p50 / p95 | 298 / 329 ms | 106 / 314 ms |
| One order, answers per second | 3.3 | 7.2 |
| Eight orders, p50 / p95 | 863 / 1,209 ms | 134 / 433 ms |
| Eight orders, answers per second | 8.5 | 36.9 |
| Five updates with one slow worker | 7.06 s | 0.66 s |

Both runtimes ran Python 229 times and exchanged 229 dynamic fetches carrying 28,156 bytes of protobuf request and response payloads, excluding frame headers. Neither called Python during a one-second idle interval. Both processed five changes for the eight West orders while a separate East invocation held its pin.

DDIR used 687 keyed peeks and 129 epochs. Each fetch checks readiness, duplicates and the value. Advancing a batch took 8.1 ms at p50 and 10.6 ms at p95. The SQL write for a nonempty mirror batch took 18.4 ms at p50 and 76.9 ms at p95. That interval excludes time waiting for the source frontier and a reader's next poll. The mirror contained 678 rows before maintenance, including withdrawals and diagnostic values.

A separate release run measured 146 ms and 144 ms medians for one and eight orders. The debug build measured 423 ms and 738 ms, with a median 113 ms inside batch advancement. Build mode materially affects this test. For further tuning, instrument source progress and publication latency before changing the worker protocol. The fixed-workload results do not establish a general speedup.

## Incremental loops

The [loop fixture](../scripts/compare_runtime.py) accumulates a sum. Editing the last value leaves the prefix unchanged. Editing the first changes every incoming state after it. The two runtimes ran the same number of user transitions. Times below are single observations in milliseconds.

| Inputs | Change | Python turns | SQL ms | DDIR release ms |
| ---: | --- | ---: | ---: | ---: |
| 8 | Initial | 8 | 514 | 162 |
| 8 | Last | 1 | 1,212 | 159 |
| 8 | First | 8 | 843 | 164 |
| 32 | Initial | 32 | 578 | 171 |
| 32 | Last | 1 | 1,392 | 176 |
| 32 | First | 32 | 1,033 | 251 |

The [range test](../tests/ddir/test_graph.py) separately checks early cutoff in the middle. Changing box five within its band runs one transition. Crossing the boundary runs turns five through eight. A disconnected suffix can still be lost across suspension. Changed ranges still use SDK composition.

## What trim released

The [retention probe](../scripts/ddir_retention.py) replaces one driver, one root and one witness for 2,000 epochs. It holds the lookup floor at 100 through epoch 1,000. It then advances the floor with each update. The server could read the old value while pinned and rejected the same read immediately after trim. The visible root, witness and current head counts each stayed at one at every checkpoint.

| Epoch | Lookup floor | DDIR server RSS in KiB |
| ---: | ---: | ---: |
| 100 | 100 | 28,384 |
| 500 | 100 | 33,456 |
| 1,000 | 100 | 40,256 |
| 1,001 | 1,001 | 40,256 |
| 1,500 | 1,500 | 40,256 |
| 2,000 | 2,000 | 40,256 |

Resident memory plateaued after trim. The allocator retained memory. This finite run leaves longer-term growth open. The probe excludes Python and Materialize. New business identities, revision heads for absences, permanent receipts, seals, the delivery log and unmaintained mirror versions can all grow independently. Mirror maintenance only removes superseded publications.

## Reproduce

Run from the DDIR checkout on a machine with Cargo, uv, ps, pgrep and a reachable Materialize. Set `MZ_URL` for a different port. Use a fresh scratch instance for timings. The archive needs the baseline Git object locally.

```sh
uv sync --locked
scripts/build_ddir.sh --release
export MZ_WORKFLOWS_DDIR_SERVER="$PWD/vendor/differential-dataflow/target/release/ddir_server"
baseline=$(mktemp -d)
git archive a63416b src examples tests | tar -x -C "$baseline"
for root in "$baseline" "$PWD"; do
    PYTHONPATH="$root/src:$root" .venv/bin/python scripts/compare_runtime.py
    PYTHONPATH="$root/src:$root" .venv/bin/python scripts/compare_runtime.py --loops
done
uv run python -m scripts.ddir_retention
uv run python -m scripts.compare_resolver
MZ_REQUIRED=1 uv run pytest -q
```
