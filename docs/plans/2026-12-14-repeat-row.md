# Blind retractions for workflow maintenance

The [installed maintainer](../../src/mz_workflows/runtime/maintenance.py) probes the flag at startup. When enabled it reads bounded groups of exact rows by index and applies negative copies in one transaction. When disabled it deletes by group ID. Both paths use the same [retirement views](../../src/mz_workflows/runtime/sql/prefix.sql). The runtime never sets the flag.

## Why this works

In the Materialize checkout at `c09c474788`, [repeat_row](https://github.com/MaterializeInc/materialize/blob/c09c474788134c6e0bc08846d8c7639df8fcbec0/src/expr/src/relation/func.rs#L3706) returns a zero-column row with the requested signed differential weight. The SQL function is [gated](https://github.com/MaterializeInc/materialize/blob/c09c474788134c6e0bc08846d8c7639df8fcbec0/src/sql/src/func.rs#L4838) by [enable_repeat_row](https://github.com/MaterializeInc/materialize/blob/c09c474788134c6e0bc08846d8c7639df8fcbec0/src/sql/src/session/vars/definitions.rs#L2032), which defaults to false.

Suppose these two assignment rows are both eligible for removal. The second is an obsolete progress marker.

```sql
INSERT INTO mw.assignments
SELECT v.*
FROM (VALUES ('ticket-a'::text, 41::bigint), (NULL::text, 41::bigint)) AS v,
     repeat_row(-1);
```

The [adapter](https://github.com/MaterializeInc/materialize/blob/c09c474788134c6e0bc08846d8c7639df8fcbec0/src/adapter/src/client.rs#L1896) checks for read dependencies, optimizes the input and takes the blind write path when it folds to a constant without `RETURNING`. [insert_constant and send_diffs](https://github.com/MaterializeInc/materialize/blob/c09c474788134c6e0bc08846d8c7639df8fcbec0/src/adapter/src/coord/sequencer.rs#L733) preserve the signed changes. The reported affected count uses absolute weights. It cannot establish that a matching positive row existed.

Using `INSERT INTO … SELECT … FROM retire_rows, repeat_row(-1)` directly would still read a relation. Instead the runtime binds typed values from a previous indexed read. On v26.47.0 the constant SELECT explains as a fast-path constant. Multiple such statements against different tables succeeded in one explicit transaction.

## What to retract

The [original maintenance code](https://github.com/sjwiesman/mz-agents/blob/660ceddc61e9e7efb7583b26438af853e6d743c5/src/mz_workflows/runtime/prefix.py) reads up to four sets of keys and issues separate deletes. The [resolver](../../src/mz_workflows/runtime/sql/prefix.sql) already determines the safe sets. The experiment combines them in one indexed view.

- For each rejected or checkpointed ticket, emit all access rows, including read-only accesses with null payloads, and its assignment. Emit any already orphaned assignments separately. The two assignment sets are disjoint at a single pin.
- Emit only markers below the closed prefix. A batch with no winners must still advance the prefix.
- Emit every row of obsolete checkpoint images, including null markers. Preserve the selected image and the uncheckpointed tail.
- Never split a ticket across commits. Removing a losing ticket's conflicting read alone can make its remaining writes win. Batch by complete tickets, then chunk the bound parameters inside the transaction. The benchmark uses 256 rows per statement.

A single maintainer is a correctness requirement. A duplicate retraction, a reconstructed payload with different bytes, or two cleaners racing on one snapshot can create a negative multiplicity. [Materialize's negative multiplicity tests](https://github.com/MaterializeInc/materialize/blob/c09c474788134c6e0bc08846d8c7639df8fcbec0/test/testdrive/negative-multiplicities.td) demonstrate the resulting errors. Keep the original text including JSON encodings, nulls and timestamps. Forbid overlapping cleanup jobs. Never replay an uncertain write. The experiment assumes uninterrupted execution.

## Original experiment

The [original benchmark](https://github.com/sjwiesman/mz-agents/blob/660ceddc61e9e7efb7583b26438af853e6d743c5/scripts/repeat_row_bench.py) uses the prior ID-based implementation as its baseline. The [samples](data/2026-12-14-repeat-row.jsonl) are medians of five passes per method after one warmup. Order rotates. The local Docker image is `materialize/materialized:v26.47.0`. All methods run against the same engine SQL and benchmark indexes. Each ticket reads one guard and writes one value. A rejection loses on the guard alone. A checkpoint replaces a fixed set of winners and retires the prior image. The seed and checkpoint copy are outside the timer.

Each cell gives **acknowledgment / verified time** in milliseconds from the start of cleanup. Acknowledgment includes reading the retirement set and committing the writes. Verified time also includes a common query that checks all visible heads, their original tickets and epochs, and empty retirement and submission sets. The batched delete control reads keys once and combines old markers and assignments in one delete. The retraction method reads the full indexed rows once.

| Retired work | Tickets | Value bytes | Original | Batched delete | Blind retraction |
| --- | ---: | ---: | ---: | ---: | ---: |
| Checkpoint | 512 | 64 | 784.6 / 1,061.1 | 406.0 / 642.7 | 232.8 / 508.0 |
| Checkpoint | 128 | 4,096 | 569.6 / 761.1 | 387.4 / 605.3 | 123.9 / 333.8 |
| Checkpoint | 128 | 64 | 418.8 / 617.0 | 332.6 / 559.1 | 108.7 / 327.5 |
| Rejections | 512 | 64 | 428.3 / 679.3 | 228.2 / 497.9 | 159.4 / 515.6 |
| Rejections | 128 | 4,096 | 324.0 / 578.1 | 165.0 / 471.1 | 78.5 / 437.6 |
| Rejections | 128 | 64 | 385.8 / 567.1 | 178.4 / 438.2 | 78.2 / 420.0 |

For checkpoint cleanup the verified medians improved by 1.88× to 2.28× over the original implementation. The gain for rejected proposals was smaller, 1.32× to 1.35×. Batching ordinary deletes captured most of that latter gain. At 512 rejected tickets the batched delete had a slightly lower verified median than retraction despite taking longer to acknowledge. Five samples are insufficient to establish a small difference like this one.

## Installed path

The [bounded benchmark](data/2026-12-14-bounded-maintenance.jsonl) uses the same workload and timing boundaries in a separate run. The ID control reads all eligible group keys and calls the fallback deletion code. The full scan reads all eligible rows and writes negative copies. The installed path first selects a bounded set of group keys and fetches the corresponding rows by index. The limit here fits one complete wave, including the previous marker and any obsolete checkpoint. Each cell reports median acknowledgment / verified time in milliseconds.

| Retired work | Tickets | Value bytes | ID deletes | Full scan | Bounded retraction |
| --- | ---: | ---: | ---: | ---: | ---: |
| Checkpoint | 512 | 64 | 381.6 / 624.7 | 236.7 / 478.3 | 272.1 / 536.3 |
| Checkpoint | 128 | 4,096 | 431.1 / 727.2 | 156.2 / 462.8 | 163.5 / 503.3 |
| Checkpoint | 128 | 64 | 347.9 / 539.2 | 115.8 / 396.6 | 127.7 / 451.2 |
| Rejections | 512 | 64 | 204.6 / 550.7 | 162.6 / 499.1 | 220.9 / 516.5 |
| Rejections | 128 | 4,096 | 215.3 / 657.2 | 121.9 / 516.1 | 122.1 / 531.5 |
| Rejections | 128 | 64 | 200.2 / 445.9 | 78.9 / 411.7 | 87.1 / 413.1 |

Bounded retractions reached the verified result sooner than ID deletes in these six samples. With 512 rejected tickets, ID deletion acknowledged first. Reading every eligible row was usually faster than looking up the selected groups when every eligible group fit in the batch. The installed path bounds the number of groups fetched even with a backlog. A single large ticket or checkpoint image can still require a large transaction.

## Recommended design

Run one maintainer. Measure the extra index and wire traffic on the target workload. The experiment measures local cleanup latency, including the cost of returning payloads over a loopback connection. It does not measure storage compaction time, total CPU, foreground throughput under contention or a remote deployment. In particular the extra indexes are installed for every method and their construction and steady-state upkeep are outside the comparison.

The CLI drains bounded snapshots. A continuous alternative would subscribe to the indexed retirement rows with progress. Buffer positive updates until their timestamp closes, then write complete batches. Ignore negative updates from cleanup itself. Use one consumer and one source of retirement work. A polling maintainer and a live subscription must never both act on the same rows. The benchmark's separate stream probe checks the feedback signs, an unpublished ticket and successful publication after cleanup. The timing comparison uses snapshot reads.

The next experiment would combine installing a new image and retracting the rows it supersedes. One snapshot would supply the image, its cut, the exact prior image and all assigned log rows through the cut. A single blind transaction would install the replacement and retire the old rows. This needs a transaction size bound and a check with writers advancing the tail. Keep this path separate from continuous cleanup unless both share one authority over every row.

## Reproduce locally

The [benchmark](../../scripts/repeat_row_bench.py) compares the installed bounded path, batched ID deletion, and an unbounded scan of all eligible rows. For the original three methods and measurements, use commit `660cedd`.

Use a disposable instance. The flag applies system-wide. These commands leave the regular development instance alone.

```sh
docker run --rm -d --name mw-repeat-test -p 127.0.0.1:16885:6875 materialize/materialized:v26.47.0
scripts/enable_repeat_row.sh mw-repeat-test
MZ_URL=postgresql://materialize@127.0.0.1:16885/materialize uv run python -m scripts.repeat_row_bench
docker stop mw-repeat-test
```
