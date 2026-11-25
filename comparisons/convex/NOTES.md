# Convex

Written for `REACTIVITY.md` against `convex` 1.51.0, `@convex-dev/workflow` 0.5.0 (on `@convex-dev/workpool` 0.4.16), `convex-helpers` 0.1.136 and, for the bridge, the `convex` PyPI client 0.8.1. Only the reactive scenarios exist: S2c, S3c, S9 and S10.

**The functions are TypeScript, not Python.** Convex runs only JavaScript or TypeScript functions. The Python client calls functions from outside, and that is the only Python here (`cdc_bridge.py`). This breaks the repository's Python rule, and it is a finding: a Python team adopting Convex writes its workflows in another language.

Lines are counted without imports, blank lines, comments or docstrings, by the same rule as `REACTIVITY.md`.

```
convex/convex.config.ts   installs the workflow component
convex/schema.ts          the mirror tables and the correlation tables
convex/functions.ts       the workflow manager, the trigger registry, mutations that run triggers (11)
convex/mirror.ts          the mutation the CDC bridge calls, which loads every trigger (30)
convex/steps.ts           S1's reads and one action per external call (54)
convex/services.ts        the TypeScript twin of common/services.py, stubs
convex/s2c_chargeback.ts, s3c_delivery.ts, s9_recall_hold.ts, s10_gold_perk.ts
cdc_bridge.py             Debezium/Kafka consumer that calls mirror:apply (27)
races.test.ts             the interleavings, on convex-test
gen_offline.cjs           writes convex/_generated without a deployment
```

`npm install`, then `npm run typecheck` and `npm test`.

## Verification

| What | Status |
|---|---|
| Typecheck | `tsc --noEmit -p convex`, clean, strict. `convex/_generated` was written by `gen_offline.cjs` from the `convex` package's own codegen templates, because `npx convex codegen` needs a deployment. |
| Interleavings | **Run on convex-test** 0.0.75 with vitest 3.2.7: 22 tests pass. convex-test is Convex's in-process mock backend. It runs the real `@convex-dev/workflow`, workpool and `convex-helpers` trigger code, with fake timers. It runs one function at a time and has no OCC. |
| Real backend | **Not run.** The self-hosted image (`ghcr.io/get-convex/convex-backend`) was denied by the registry, and `npx convex dev --local` downloads the backend binary from GitHub releases, which this session cannot reach. No container was started. |
| Bridge | `cdc_bridge.py` import-checked. Debezium and Kafka were not run. The tests call `mirror:apply`, the bridge's target, directly. |
| Harness artifact | convex-test schedules with `setTimeout`, which fires a delay over 2^31−1 ms (24.8 days) at once. The 120-day watch and 365-day membership ended immediately until the test clamped those delays. The real scheduler has no such limit: functions can run "minutes, days, and even months in the future" (https://docs.convex.dev/scheduling/scheduled-functions). |

Race tests rely on this argument. Convex's OCC "provides true serializability" (https://docs.convex.dev/database/advanced/occ). So a change that overlaps a workflow's mutation is equivalent to one committed just before it or just after it. The tests run both orders. A run on the real backend with true concurrency would be stronger evidence.

## The route

**Convex documents no route from a Postgres table to Convex code.**

- **Airbyte.** The documented import is Airbyte's Convex destination, in beta, with a deploy key holding `deployment:backups:import` (https://docs.convex.dev/production/integrations/streaming-import-export, https://docs.airbyte.com/integrations/destinations/convex). Fivetran import "is not supported".
  - Airbyte runs batch syncs, "at most every 60 minutes" on Cloud Standard and every 15 minutes on Cloud Plus (https://docs.airbyte.com/platform/using-airbyte/core-concepts/sync-schedules).
  - Imports run no mutation, so they run no trigger. `convex-helpers` triggers "only run through `mutation`s and `internalMutation`s when wrapped with `customFunction`s", and not for dashboard edits or `npx convex import` (convex-helpers README, "Triggers").
  - Imported rows do update client subscriptions. But a server function cannot subscribe to anything. `GenericActionCtx` has `runQuery`, `runMutation`, `runAction`, `scheduler`, `auth`, `storage` and `vectorSearch`. `onUpdate`/`subscribe` exist only on the clients, the browser, Node, Python and Rust ones (https://docs.convex.dev/realtime, which says "Convex has native subscription support for Python and Rust"). A workflow therefore learns of an imported row only from a cron that polls, or from an external process that subscribes with a client and calls a mutation.
- **Debezium.** The route used here is Postgres logical replication, Debezium on Kafka Connect, and `cdc_bridge.py`. It calls the public `mirror:apply` mutation once per change event, guarded by a shared secret. That mutation writes the mirror row, and the scenarios' triggers run in the same transaction. They call the workflow component's `start`, `sendEvent` and `scheduler` there. This route is not in Convex's documentation. It is the shape of Temporal's bridge, with a mutation where Temporal has Signal-With-Start.
- **Triggers load per module.** Triggers run only in functions whose module loaded their registration. So `mirror.ts` imports the four scenario modules for their side effects. If that import is forgotten, the write commits and nothing reacts.

| On the other team's database | Between the database and the workflows | Code the user owns for routing |
|---|---|---|
| Logical replication, a replication user | Debezium on Kafka Connect, a Kafka topic per table, the bridge process. Or Airbyte (beta, batch) plus a poller or an external subscriber | `cdc_bridge.py` 27 and `mirror.ts` 30, shared. Per scenario, a trigger and a correlation table: 7 to 12 lines of trigger |

**If the data already lived in Convex,** the other team's mutations would have to be built with the wrapped `mutation` from `functions.ts` for the triggers to run. That couples their code to ours in one deployment, as DBOS's trigger is DDL on their table. A throwing trigger aborts their write, also as in DBOS. The routing then needs no infrastructure.

**The workflow body is still not reactive.** `@convex-dev/workflow` is a journal-replay engine like DBOS's or Temporal's. A step's result is recorded, nothing re-runs when the data behind it changes, and a change reaches the workflow only as an event that someone sends. Reactivity in Convex is in the queries a client subscribes to. Here that gives one real gain: the reviewers' queue is a reactive query, so a request withdrawn by a trigger leaves every reviewer's screen in the same transaction.

What Convex gives that the trigger routes elsewhere do not is **serializable transactions spanning the source row, the correlation table, the scheduler and the workflow component**. A read and a registration in one mutation cannot miss a change, so I8 and W3 cannot occur. Named events are buffered: "the first un-consumed event with the name" is consumed, "and will continue immediately if one was already sent" (`@convex-dev/workflow` README, "Waiting for external events"). An event that arrives early is not lost, unlike Inngest's `wait_for_event`.

## S2c. React to a chargeback

- **LOC:** 147, plus 16 lines of schema for `tickets`. S1's reads and actions in `steps.ts` (54) are shared and not counted.
- **Difficulty:** 4.
- **Concepts (10):**
  - a trigger on the mirror
  - the `tickets` correlation table with a `stage` the trigger reads
  - a reactive query for the reviewers' queue
  - `decide` refusing answers while a chargeback is open
  - `awaitEvent` for the approval
  - a scheduled mutation for the four-hour deadline, because `awaitEvent` has no timeout and steps cannot race
  - `claimRefund`, a mutation that re-reads the flag and moves the stage in one transaction
  - a scheduled event that ends the 120-day watch
  - `claimReversal`, the re-read before reversing
  - `retry: false` for mail, and `PermanentFailure` caught inside the refund action
- **How it works:**
  - The trigger copies `open_chargeback` onto the ticket. That hides or shows the review request in the CDC write's own transaction.
  - For a ticket whose refund is being sent or was sent, the trigger also sends a `chargeback` event.
  - The workflow decides through mutations that read the flag and advance the stage atomically. After the refund it loops on `awaitEvent("chargeback")` until a re-read confirms and it reverses, or the watch ends.
- **Gaps:**
  - The same hand-written pieces as DBOS and Temporal: the re-read before the refund, the watch after it, the compensation branch, the withdrawal, and the stage bookkeeping.
  - The workflow reads the mirror, so its re-reads are only as fresh as the pipeline. A chargeback committed in Postgres but not yet mirrored lets the refund through, and the event reverses it later (I4/I5).
  - The model is asked even when a chargeback is open at the start, as in DBOS, so that a chargeback that clears can carry on.
  - Who writes the compensation: the author, in `claimReversal` and the reversal branch.

## S3c. Wait for a data condition

- **LOC:** 47, plus 1 line of schema.
- **Difficulty:** 2.
- **Concepts (5):** a trigger, the `waits` table, a `register` mutation that reads and registers in one transaction, a scheduled `expire`, and `awaitEvent`.
- **How it works:** `register` returns true if the shipment is already delivered. Otherwise it records the wait and schedules the seven-day deadline. Whichever of the trigger and `expire` deletes the wait sends the one `delivery` event, with `true` or `false`.
- **Gaps:** none beyond the pipeline's lag. The read-and-register race is closed by the transaction, with no second read at the deadline.

## S9. Fan-out whose membership changes

- **LOC:** 27, plus 1 line of schema.
- **Difficulty:** 2.
- **Concepts (4):** a trigger that starts a workflow (`startAsync`) in the inserting transaction and records it in `holds`, `sendEvent("lifted")` on delete, `awaitEvent`, and keys derived from `step.workflowId`.
- **How it works:** one workflow per stay of the row: hold, mail, await `lifted`, release. A delete forgets the workflow, so a new insert starts a new one.
- **Gaps:**
  - Who writes the compensation: the author, as the release after `awaitEvent`.
  - A delete before the hold is placed still holds, then releases.

## S10. An entitlement that tracks a policy

- **LOC:** 57, plus 1 line of schema.
- **Difficulty:** 3.
- **Concepts (5):** a trigger that sends the new tier, the `perk_trackers` table, an `awaitEvent` loop that reconciles "granted" with "gold", a scheduled end-of-year event, and `handOver`.
- **How it works:** the DBOS shape. A key per iteration keeps each grant and revoke distinct.
- **Gaps:** there is no continue-as-new. The journal is replayed on every step and capped at 8 MiB (README, "Limitations"). So after 500 iterations `handOver` starts a fresh workflow and repoints the tracker in one mutation. The new workflow reads the tier first, so a change sent to the old one in between is not lost.

## Interleavings

**Run** means run on convex-test.

| | Convex |
|---|---|
| I1. Opens before the decision | Right. The model is asked, and the claim refuses the refund. **Run** |
| I2. Opens while a person is asked, then clears | Right. The request leaves the reactive queue in the CDC write's transaction and returns. An answer given meanwhile is refused. The four-hour deadline does not restart (I2b). **Run** |
| I3. Opens after the decision, before the refund | Right, by `claimRefund`. **Run** |
| I4. Opens during the provider call | Refunded, then reversed once. The event sent mid-call is buffered. **Run** |
| I5. Opens after the refund | Reversed once. **Run** |
| I6. Opens after the refund and clears at once | Not reversed, by the re-read in `claimReversal`. **Run** |
| I7. Several changes with no time between | During the approval, open then clear: one request, one refund, one mail. After the refund, open, clear, open: reversed once. **Run** |
| I8. Change commits around the workflow's start | Cannot occur as a miss. Registration and every later read are serializable against the trigger. Run as three serial orders: before registration, between registration and the first step, after the refund. Against Postgres it is right, late by the pipeline's lag. **Run** |
| W1 | Right. **Run** |
| W2 | Right. **Run** |
| W3 | Cannot occur. Run as both serial orders, before `register` and between `register` and `awaitEvent`. **Run** |
| W4 | Apology at the deadline. **Run** |
| W5 | Stale. Reasoned |
| W6 | Survey. The trigger sees the transition. **Run** |
| F1, F2 | One hold each, released once. **Run** |
| F3 | Hold, then release. **Run** |
| F4 | Hold, then release. **Run** |
| F5, F7 | Held again, by a new workflow per insert. **Run** |
| F6 | Hold, release, hold. The release and second hold come from two workflows, so their order is not fixed. **Run** |
| E1 to E3, E6 | Right. Three grants, two revokes. **Run** |
| E4 | Revoke, then grant. **Run** |
| E5 | Granted, then revoked. **Run** |

## Running it

| | Convex |
|---|---|
| Availability | 2 on Convex Cloud, which is managed. 4 self-hosted: one backend process on SQLite, or on Postgres or MySQL, with no documented failover (https://github.com/get-convex/convex-backend/blob/main/self-hosted/README.md) |
| Footprint | one backend, cloud or one container, plus the CDC route: Debezium, Kafka and the bridge, or Airbyte |
| Latency per awaited answer | a mutation commit and a workpool hop, not measured. CDC adds Debezium's lag, and Airbyte adds 15 to 60 minutes |
| Maturity | the platform is broadly used. `@convex-dev/workflow` is 0.x with no versioning API: changed steps fail with a determinism violation (README, "Limitations", https://github.com/convex/workflow/issues/35). The Airbyte import is beta, and triggers live in a helper library |

## Strengths

1. **Serializable transactions over everything.** The source mirror, the correlation tables, the scheduler and the workflow component share one store. The registration races of I8 and W3 cannot occur, and starting a workflow is atomic with the row that caused it (S9).
2. **Buffered named events.** An event sent before the workflow awaits it is kept, which closes the "event before the wait" gap of I4, F3 and W3 without extra code.
3. **Reactive queries for the people in the loop.** The reviewers' queue updates the moment a trigger withdraws a request, with no notification code.

## Pains

1. **No route from another team's database runs code.** Airbyte imports are batch, in beta, and bypass triggers. A server function cannot subscribe to a query. The working route is Debezium, Kafka and a hand-written bridge, and triggers fire only if the right module loaded them.
2. **The workflow is a replay engine, not a reactive one.** S2c is 147 lines of the same handler, re-read, watch and compensation as DBOS. `awaitEvent` has no timeout and steps cannot race, so every deadline is a scheduled mutation that sends an event. There is no continue-as-new and no versioning API.
3. **TypeScript only, with tooling friction.** Codegen needs a deployment, type cycles need explicit return types, and journal limits are 1 MB of step data and 8 MiB of journal.
