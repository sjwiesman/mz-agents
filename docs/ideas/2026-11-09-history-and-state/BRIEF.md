# Brief: making mz-agents the best framework in the comparison

## Context

mz-agents is a durable workflow and agent framework built on Materialize. The repo is /Users/sjwiesman/mz-agents.

The model: a step run is a transaction. It reads a snapshot, the engine records the read set with the values seen, and the step declares its wants (output, model/tool calls, approvals, timers, children, effects). Validation never stops. When any recorded read no longer matches the current value, the run is rolled back and the step re-executes from the top. Its new declarations replace the old ones. Effects commit through a gate keyed by business key. Committed effects that no live run declares any more are compensated by a revisit handler. Everything is SQL views over insert-only tables, maintained incrementally by Materialize.

Read, in this order:
1. docs/papers/mz-agents.md, the best statement of the model, including some designs not built yet.
2. comparisons/README.md, the seven scenarios.
3. comparisons/COMPARISON.md and /tmp/framework-review/REVIEW.md, the results. The second is an independent blind review.
4. comparisons/mz_agents/ (code and NOTES.md). Skim comparisons/{temporal,restate,dbos}/ for how the others do it.
5. As needed: docs/plans/2026-11-06-own-writes.md, docs/plans/2026-11-07-read-rounds.md, docs/plans/2026-11-09-simplification.md, src/mz_agents/sdk/ (ctx.py, declarations.py) and src/mz_agents/runtime/sql/.

## Where mz-agents wins

Reacting to data other teams write, with no polling or CDC plumbing (S2, S3). Content-identified effects with dedup, conflicts and settle windows (S4). Waiting cases pick up new code and policy without replay constraints. At-most-once for non-idempotent effects, with doubt surfaced to an operator.

## Where it loses: "work should stay as it was when it happened"

Every read stays a live premise until the case finishes, and the step replays from the top. That is great for decisions that should track the world. It is costly for work that should be fixed once done:
- **S5 chat.** An earlier turn re-derives if an order it looked at changes, so each message became its own child case. History is carried in child input, which is quadratic.
- **S2.** A lowered refund policy during the 120-day chargeback watch re-asks approval for a refund already paid, and a decline reverses it. There is no read-once or pinned read.
- **S6.** 200 pages means 202 runs and about 20k intent rows. Each run replays all earlier pages. Accumulators cannot be checkpointed.
- **S7.** The saga is hand-written. Revisit handlers do not fit compensation on a later failure.
- **Action return values are discarded.** The outbox has no result column, so the tracking number and booking references are recovered by replaying through a tool.
- **No expiry on shared identities.** Effect IDs are global and children are keyed by (workflow, key) forever. A legitimate repeat refund of the same amount next year collapses into the old one.
- **The own-writes hazard.** A decision that depends on a field its own effect changes flips on re-run.
- **Missing primitives.** No timeout on `ctx.child`, no first-of-several wait. Deadlines carry only from the previous run, so a flapping input restarts an approval clock.

The others (Temporal, Restate, DBOS) are durable programs. Local state, loops and `try/except` survive crashes because a journal replays them. They are blind to outside data and carry versioning or determinism burdens.

## The goal

Think broadly about what it would take for mz-agents to be the best framework across all seven scenarios: keep its reactive strengths, and make "work stays as it was when it happened" cheap and natural. The user floated "maybe we support these things by writing two tables, or we do something else". Go big. Changing the model, the API or the storage is all on the table. Rank ideas by leverage, not by ease.

## Output

Write your proposal to /private/tmp/claude-501/-Users-sjwiesman-mz-agents/250b8728-8cfd-4879-9e6e-7e0260082384/scratchpad/ideas/<your-angle>.md. Do not edit anything in the repo.

Include:
- **At least three distinct ideas**, each with:
  - the core concept, stated precisely;
  - what the user-facing API looks like, with code for at least two of S2, S5, S6 or S7 rewritten under it;
  - what changes in the engine (tables, views, runtime);
  - which of the problems above it solves, and which it does not;
  - what it costs or breaks, including what happens to the reactive strengths and to the existing guarantees;
  - honest risks.
- **Your single recommendation**, and why.

Prose: concise, no em-dashes, avoid semicolons.

Return a summary of about 400 words.
