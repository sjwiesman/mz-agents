# Optimistic transactions on one live subscription

This is an executable reference on Materialize. The deployed runtime still uses [keyed certification](2026-12-14-optimistic-admission.md). The reference tests whether a writer can submit a whole transaction without checking any other writer's status, then let indexed views select the survivors and expose irreversible requests.

## Run it

Use the repository's local Materialize or set `MZ_URL`. Each command creates and drops scratch databases. Provider delivery is simulated. No API key is required.

```sh
uv run python -m scripts.prefix_demo
MZ_REQUIRED=1 uv run pytest -q tests/engine/test_prefix.py
uv run python -m scripts.prefix_bench
```

The [demo](../../scripts/prefix_demo.py) pauses the ordering relay. Two clients see the same available budget unit and an unclaimed commit key. Each submits its own output, claim, charge and request in one blind insert. Both inserts finish while the relay is paused. Neither output is visible and the outbox is empty. After the relay runs, a subscriber gets one request. A delayed contender with a smaller ticket and a different resource loses on the budget alone. Maintenance deletes both losers. The winner's output and request remain visible.

## Where order comes from

[McSherry's transaction model](https://github.com/frankmcsherry/blog/blob/master/posts/2025-04-27.md) resolves conflicting reads and writes in the data plane. The extra requirement for workflows is knowing when a result can safely trigger an external call. The [earlier reference](../../tests/reference/occ.sql) relies on explicit seals from two trusted producers. Here any number of clients can append independently.

1. Start a single [relay](../../tests/reference/prefix.py) on a fresh, empty installation. Wait for the first progress row before enabling clients. The relay consumes the indexed `submitted` view with `SNAPSHOT=false` and `PROGRESS`.
2. A client reads `closed_prefix` and all application keys in one strict read-only transaction. It records absences as dependencies too. The prefix is the last **published** batch timestamp. Substituting the current wall clock or the reader's logical time could skip a conflicting write still waiting in the feed.
3. The client appends one row per key in a single `INSERT VALUES`. Each proposal has a fresh ticket, a common observed prefix, a complete set of accessed keys and at least one write. A key can be both read and written. The client needs no lock, epoch allocation, permission from another writer or synchronous response from the relay.
4. At progress time `t`, the relay publishes all as-yet-unpublished tickets with native timestamp **strictly less than** `t`. A row at exactly `t` can still arrive. One blind insert records the original timestamp of each ticket and the greatest timestamp in that insert. Several complete timestamps can share one insert. Only ticket IDs and timestamps travel through the relay. See [Materialize's progress semantics](https://materialize.com/docs/sql/subscribe/#progress).
5. The [static SQL](../../tests/reference/prefix.sql) orders transactions by `(epoch, ticket)`. A proposal loses if a surviving predecessor wrote any key it accessed after its observed prefix. This also protects writes to previously absent keys. A losing transaction contributes zero writes. The indexed `heads` view supplies the current value per key. The indexed `outbox` exposes immutable requests from survivors only.

The relay has one continuous subscription and one ordered output connection. It never reads a budget or chooses a winner. Pausing it delays finality. There is no claim of unlimited buffering or wait-free database I/O. Materialize still has normal transaction, flow control and maintenance costs. The experiment assumes an uninterrupted runtime and a trusted relay. A stream ending aborts the experiment. No restart, leader election or resumption protocol is included.

## Why a winner stays valid

Consider four proposals at one timestamp. All read the same earlier prefix.

| Ticket | Accesses | Result |
| --- | --- | --- |
| A | Writes x | Accepted |
| B | Writes x and y | Rejected because A changed x |
| C | Writes y | Accepted because B wrote nothing |
| D | Reads y and writes z | Rejected because C changed y |

Choosing an independent winner per key would lose C. The `WITH MUTUALLY RECURSIVE` view lets a rejection remove every tentative write from that transaction. Each decision depends only on earlier surviving writers. In order, the first decision is fixed, then the second, and so on through the finite closed batch. This gives the same result as serial version validation over that order. Later timestamps cannot introduce earlier predecessors. Notifications for a single timestamp may arrive in either order, which is why publishing a partial timestamp would be unsafe.

A version check also rejects a write that changed a value and restored it before validation. This is deliberately conservative. Workflow proof reuse and equal-value cutoff are separate questions. Every writer to a protected key must participate. An external view changing on its own has no entry in this version history.

## Cleanup and evidence

`losers` contains only decided rejections. Maintenance deletes **every access of one rejected ticket together**. Deleting B's x row alone would remove its conflict and could make its y write real. Removing all of B cannot change any surviving predecessor because B contributed no writes. Maintenance deletes the orphaned assignment afterwards. The latest progress marker survives even when every proposal in its batch lost. Negative subscription updates from cleanup carry no new order.

The [tests](../../tests/engine/test_prefix.py) exercise exact frontier boundaries, same-timestamp cascades, concurrent clients, delayed writes, a fresh retry, one-ticket cleanup with pending work, and indexed query plans. A seeded serial oracle checks decisions and values across 192 proposals in 12 batches, with stale prefixes, read-only dependencies and repeated cleanup. This is executable evidence for the transaction layer. It does not prove arbitrary workflow integration or exactly-once execution by a remote service.

## Local measurements

The [benchmark](../../scripts/prefix_bench.py) uses two concurrent clients and one relay on local Materialize v26.47.0. Each client submits half of the proposals in one statement. All proposals start from the same prefix and write one key. Each sample uses fresh keys. The relay waits for both appends to return, then publishes complete timestamps until every ticket is assigned. The final query verifies the number of decisions and winners. Cleanup is outside the timed interval.

| Cluster | Proposals | Keys | Winners | Both appends (ms) | Relay and decision read (ms) | Total (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 100cc | 16 | 16 | 16 | 20.4 | 33.0 | 55.2 |
| 100cc | 128 | 128 | 128 | 30.0 | 40.7 | 72.8 |
| 100cc | 128 | 16 | 16 | 35.4 | 52.2 | 84.0 |
| 100cc | 128 | 1 | 1 | 33.6 | 53.4 | 87.0 |
| 800cc | 16 | 16 | 16 | 37.5 | 90.8 | 142.9 |
| 800cc | 128 | 128 | 128 | 52.2 | 119.1 | 171.3 |
| 800cc | 128 | 16 | 16 | 48.8 | 129.0 | 179.6 |
| 800cc | 128 | 1 | 1 | 50.4 | 115.2 | 164.2 |

Each column is a separate median over five samples after one warmup, so the medians need not sum. These are small local batches. They exclude workflow evaluation, retry work and provider calls. On one hot key 127 clients would have to reconsider their decisions even though their appends completed.

## Before adopting this in the runtime

The next useful experiment is a complete reservation and reply cycle for one workflow. Model the owner and resource versions, commitment identity, budget buckets and attempt as a single proposal. Verify that the provider sees only a closed reservation, then race settlement against a new evaluation. Include a changing external input and expiration between the pin and dispatch. The current example models one permanent budget unit. Rolling windows, provider uncertainty, proof reclamation and open-ended history of successful writes need separate treatment. Contended keys can make the recursive predecessor join expensive as successful history grows.
