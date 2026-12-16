# One admission for quantities and calendars

This experiment runs [two Python workflows](demo.py) against the same [DDIR program](resolve.ddp). Start with `book`. It waits for exposure, awaits an execution, and finalizes the exact grant. Then read `schedule`. Its request needs both pallet capacity and a free dock interval. A job that loses either check occupies neither resource.

## Run it

From the repository root, build once and set the binary path in the current shell.

```sh
scripts/build_ddir.sh --release
export MZ_WORKFLOWS_DDIR_SERVER="$PWD/vendor/differential-dataflow/target/release/ddir_server"
uv run python -m research.ddir.grants.demo
uv run pytest -q research/ddir/grants
```

The demo uses a scripted venue. It sends no real trades. Order 1 temporarily holds 70, keeping order 2 out. Refusing 1 makes room for 2 without resubmitting it. The dock is occupied from 9 to 11 and 11 to 12. The 10 to 12 booking waits until its deadline. The printed receipts are read from DDIR.

For a real Materialize subscription, point `MZ_URL` at a local instance with permission to create a scratch database. The default is `postgresql://materialize@localhost:16875/materialize`. The probe drops its own database when it finishes.

```sh
uv run python -m research.ddir.grants.source
MZ_REQUIRED=1 uv run pytest -q tests/test_grant_source.py
```

[The probe](source.py) installs a waiting order for 20 shares with a ceiling of 100. It pauses the subscription consumer while the indexed mark goes from 9 to 4 and back to 9. Both changes have reached Materialize by the time it reads the first one. Processing the two closed cuts in order gives the following results.

| Mark | Result |
| ---: | --- |
| 9 | The order needs 180 and waits. |
| 4 | Hold 80. Freeze the request at 4. |
| 9 | Authorize execution of that frozen request. A successful fill books 20 shares, now valued at 180. |

This demonstrates source-time admission of an already installed instruction. The venue promises to honor the grant price in the simulation. A real venue can refuse. A source-time grant cannot guarantee execution at that price.

## Where the decisions happen

1. [The adapter](api.py) runs a trusted workflow until it reaches `await ctx.admit`. It checks the legs and deadline against the registered projection. The coroutine ends. The immutable request remains in the input relation.
2. [DDIR](resolve.ddp) applies withdrawals and verified prior transitions before choosing winners. It checks both earlier holds and higher-priority winners in the same cut. Within that cut, new grants only consume room. A credit first becomes usable at successful settlement. The recursive rule needs only earlier contenders and converges in priority order.
3. [The pump](runtime.py) consumes positive changes to `decisions`. At a grant it freezes prices at that exact cut and replays the workflow. Reaching `ctx.commit` emits a dispatch request. Only an accepted dispatch starts a provider task. A withdrawal at dispatch wins. After dispatch even a withdrawn owner must settle.
4. The pump matches the task to its original grant and replays with the definitive result. DDIR validates the transition and generation. Success replaces the hold with booked claims and publishes the receipt. Refusal releases the hold. An unknown reply or faulty formatter leaves the reservation protected and the error in `pump.unresolved`.

Inspect `await pump.view(name)` for `decisions` (generation, [phase](api.py), receipt JSON), `waiting` (priority by ID), `calendar` (interval by ID) and `used` (signed usage by lane, zero omitted). View reads in the demo are assertions. Admission never reads balances back into Python to choose a winner.

## What the prototype establishes

[Tests](test_grants.py) exercise one and four DDIR workers. The serial comparison submits 225 loads across 45 cuts with shuffled arrivals, ties, changing supply and deadlines. It compares every closing calendar, waiting set, expiry set and amount used. Targeted checks cover same-cut cancellation, late withdrawal, pre-send repricing, malformed outcomes, generation mismatch, duplicate replies and a failed finalizer. The [formal checks](../../../formal/MODEL.md#awaitable-admission-experiment) cover the smaller settlement model.

The two constraint families share one lifecycle. A conflict can be a sum or an overlapping pair. Both produce a set of blocked request IDs inside the same ordered computation. This supports pursuing the [awaitable API](../../../docs/plans/2026-12-15-awaitable-admission.md). It does not establish a safe general-purpose predicate interface.

## Scope and costs

- This is an isolated research harness. It reuses SDK capacity declarations, the DDIR server and the Materialize cut reader. Workflow replay and the scripted action run in process. There is no public SDK registration, WebSocket integration, SQL output mirror or claim on the live engine's balances.
- The adapter trusts application code. One globally unique integer ID names an immutable instruction. The order is ascending priority then ID. One registered projection per workflow authorizes claims. One capacity family supports multiple lanes. Each request has at most one half-open interval and one leg per lane. A single action can confirm the whole request or reject it. No partial fill, reassignment or release of booked inventory is modeled.
- Only quote inputs change. Confirmed withdrawal is explicit. The caller advances source time to trigger deadlines. Replays may share a source time. The single writer closes epochs while provider tasks can overlap. The harness retains request identity for its lifetime and bounds total submitted units and prices below 2³¹ and ceilings below 2⁶² for integer arithmetic.
- The first-fit rule compares competing pairs per lane or dock. Hot partitions can be quadratic. The clock join can revisit open deadlines. Before integrating, measure these costs and compare indexed overlap detection, scheduled deadlines and a quantity-only ordered scan. A finalization round trip also delays credits and can stall a lane after a confirmed fill. Compare direct settlement from registered provider outcomes.
