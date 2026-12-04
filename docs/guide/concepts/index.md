# Concepts

A materialized agent declares which actions should be in effect given the current data, and the engine keeps them in line as the data changes. These pages explain what that means and how mz-workflows runs a workflow, so you can predict what your workflow will do when data changes, when a person answers, when a payment provider times out, or when the runtime restarts. They are for anyone who writes workflows or runs them. You need to know Python and `async`. You do not need to know Materialize.

Most pages use one example: a support workflow that handles a ticket about an order, may refund the customer, and emails a reply. If you have not seen it yet, the [tutorial](../tutorial.md) builds it step by step.

## Reading order

Read [How it works](how-it-works.md) and the three pages after it in order. They give you the model. [Compared with durable workflows](compared.md) places it among other observables. The rest you can read when you need them.

| Page | What it covers |
|---|---|
| [Compared with durable workflows](compared.md) | What a materialized agent is for: a decision kept current versus a process replayed, agent frameworks, how they combine, and what a materialized agent does not do. |
| [How it works](how-it-works.md) | The whole picture on one page: a case per row, a body that re-runs from the top, maintain, commit and end. |
| [Runs and reads](runs-and-reads.md) | Cases, stays, runs, snapshots and keys. What a run records, and the statuses you see. |
| [Reacting to change](reacting-to-change.md) | What triggers a re-run, what a re-run repeats and what it does not, the settle window and flapping data. |
| [Acceptance and seals](acceptance-and-seals.md) | How a run is accepted, how steps, iterations and choices become fixed, and the three ways a case ends. |
| [Ownership](ownership.md) | What a case owns, held versus withdrawn, what an omission does to a maintained and a committed effect, and the levels of certainty. |
| [Effects](effects.md) | Maintained and committed effects, the gate, identity, business keys, attempts, `failed` versus `unknown`, and reissue. |
| [Undo](undo.md) | When a maintained effect is undone, updated or done again, why an undo waits, and `ctx.undo()` for sagas. |
| [Parents and children](parents-and-children.md) | Child cases, when a child is settled, and what a parent's ending does to its children. |
| [Time](time.md) | Timers as reads, deadlines fixed by the first run, `rows.until`, commit times, grace, and the logical clock. |
| [Guarantees](guarantees.md) | What the engine promises, under which assumptions, what it does not promise, and how the promises are checked. |
| [Glossary](glossary.md) | Every term, with a short definition and a link to the page that owns it. |

## Where to go next

- To write workflows, see [Programming](../programming/index.md), starting with [Choosing maintain or commit](../programming/maintain-or-commit.md).
- For every API and its parameters, see the [Reference](../reference/index.md).
- To run the engine and handle stuck effects, see [Operations](../operations/index.md).
- For worked designs such as sagas and human review, see [Patterns](../patterns/index.md).
