# Simplify the engine with DDIR collection functions

**Status** · Proposed, 2026-12-18. Applies to `ddir-runtime` only. It changes how the engine is written, not what it decides. The [runtime plan](2026-12-15-ddir-runtime.md), [runtime boundary](2026-12-17-ddir-runtime-boundary.md) and [formal model](../../formal/MODEL.md) stay authoritative for semantics.

The vendored DDIR at [8f78e9b6](../../vendor/README.md) adds [generic collection functions](../../vendor/differential-dataflow/interactive/LANGUAGE.md#collection-functions-experimental). A `func` has named, typed inputs and outputs. Each `call` expands to a region at the caller's time. Today the engine is 17 DDP files that [engine.py](../../src/mz_workflows/runtime/engine.py) joins into one 4,400-line program. Every `let` is a global name. Files depend on each other through names they never declare. For example, `providers.ddp` reads `inverses` from `allocations.ddp`. Tests and research programs change the engine by string replacement. Functions let us remove all three problems.

## The idea: a pure core inside a stateful shell

Each epoch, the engine takes the previous state and the new inputs and computes the next state and its outputs. Write it that way.

- **Shell.** One root file, `engine.ddp`, holds everything a function cannot hold. That is every `input`, every `var` and `set`, every operator that reads time, and every `output`. The operators that read time are `lift`, `delay` and DDIR's built-in `sum`, which expands to `lift`. The engine sums only with the built-in `sum`, so every sum lives in the shell. The shell calls the modules in dataflow order. It is the only place where module outputs meet, so it becomes the single map of the engine.
- **Core.** Each current file becomes one or more concrete functions. One example is `func resolve { input checks; input edits; input revisions; input replies; output latest; output owners; }`. A module reads the previous state as an input and returns the next state as an output. The shell feeds that output to `set`. Module signatures list their row shapes. They replace the `--   name   key -> value` comments, which nothing checks.
- **Library.** `lib.ddp` holds about ten generic functions. They replace the patterns that are now copied by hand across files.

DDIR type-checks every function even when nothing calls it, so each module has a checked interface. The new language matches CLAUDE.md's rules. Policy and work selection stay in the dataflow. Python still only moves facts.

### What the vendored DDIR allows

These results come from small programs run with `ddir-plan` at 8f78e9b6.

| Works inside a function | Rejected inside a function |
| --- | --- |
| `map`, `filter`, joins, rule joins, anti-joins, `distinct`, `count`, `min`, `reduce(limit n, …)` | `lift`, `delay`, `join_function`, `half_join` |
| Root `struct`, `enum` and `type` declarations, including field access on an opaque `T` paired with a struct | The built-in `sum` |
| Inner `loop`s with `var` and `set` | Feedback at the function's root, and recursive calls |
| A caller's `var` fed from a function output, such as `set saved = r::next` | Scalar parameters, so `limit WORKERS` stays a literal. Including another file, so composition is still by concatenation. |

A `reduce` with `fold_add` compiles inside a function, but the engine does not use it. A hand-written sum rereads each group on every change and can disagree with `sum` on zero totals. Use only the built-in `sum`, in the shell.

## The shared library

These are the instances that the [survey](#survey-method) found. The counts are approximate. Line numbers drift, so the table names relations instead.

| Function | Pattern it replaces | Current copies |
| --- | --- | --- |
| `retain<K, V, B>{old, touched, fresh, keep}` | Replace the touched keys, then keep only the reachable ones | `nodes`, `reads`, `links` and `versions` in nodes. `uses` in receipts. Providers, allocations and budgets state. That is 8 copies. |
| `replace<K, V, B>{old, touched, fresh}` | `old * !touched + fresh` without reachability | resolver `revisions`. receipts `carry`, `previous_receipts` and `failures`. samples `counts_now`. admission `remaining_choices`, `continuing`, `unchanged` and `still_parked`. |
| `reach<K>{seeds, edges}` | A fixed-point traversal | nodes `reach` and graph `walk`. graph `walk` is the upstream example verbatim. graph `invalidate` needs two edge sets. |
| `propagate<K, V>{seeds, edges}` | Carry a value along edges | nodes `compose` and validation `span_tree` |
| `rank<O>{items}` and `pair<A, B>{left, right}` | Number up to `WORKERS` items, then match equal ranks | assignment `jobs`, `workers` and `matched` |
| `auction<L, R, V>{races}` | The smallest resource per lane wins. The others wait. | allocations and budgets |
| `split<K, A, B>{left, right}` returns `both`, `left_only` and `right_only` | An outer join with zero defaults. The caller fills in the zero. | admission `debits`/`credits`, `high`/`low`, `free_zero`/`room`, `bare`/`valued` and `no_hold`/`preliminary` |
| `unique<K, V>` and `duplicates<K, V>` | Veto by cardinality, with `count \| filter(n ne 1)` | About 12 copies in validation. Also inputs `duplicates`, receipts `collisions`, admission page sizes and waits. |
| `stamp<K, V, T>{rows, clock}` | Pair each row with the current cut | delivery ×4, assignment ×2, allocations, samples, nodes and admission |
| `attach<T, O, Q, V>{owners, facts}` | Re-key invocation facts by owner or site | nodes ×3, receipts, and about 10 copies in intake |
| `latest<K, V>{rows: (K, (int, V))}` | Argmax done as `min` over a negated int | nodes, receipts, providers, intake and graph |

Validation then reduces to one `func check` per counterexample, each returning `(Ticket, ())`. The 28-term `invalid_stream` union shrinks to a list of calls.

## What stays in the shell

Operators that read time cannot move. Gather them in one section of `engine.ddp`, so that every timing rule in the engine appears on one screen.

- **Change-time pulses.** These use the shape `x - (x | delay(t + 1))`. They appear in guards `row_edits` and `readiness_edits`, inputs `reply_time`, admission `resolution_time`, assignment ×2 and allocations `selection_time`. Some modules use a pulse midway through their logic. Split each such module into two functions around the pulse.
- **Expiry by delay.** This appears in receipts, samples, budgets, graph `awake` and providers.
- **Every `sum`.** This includes admission's `debits_in`/`credits_in`, `high`/`low` and ticket-prefix loop `admit`, and the rolling totals in allocations and budgets. A module that needs a total takes it as an input. The shell computes the total from the module's output, so the module splits into two functions around the `sum`. `admit` reads `sum` inside a loop, so it stays in the shell whole.
- **Every `var`.** Each one is a single line next to the `set` that feeds it from a module output.

Find out whether the scalar pulses `reply_time`, `resolution_time`, `selection_time` and `dispatch_time` are always equal. If so, merge them into one clock. Do not assume they are. Each one marks the change times of a different collection.

## Python and test simplifications

Each function becomes a test seam. A test assembles `types + lib + module + harness.ddp`. The harness feeds the inputs and calls the function. This replaces every textual patch of the engine:

| Site | Today | After |
| --- | --- | --- |
| [test_providers](../../tests/ddir/test_providers.py) | Five `.replace` edits on program text | A harness calls `providers` and `allocations` |
| [test_pinned](../../tests/ddir/test_pinned.py), test_admission, test_assignment | Patch or append outputs to `program(1)` | Use the named output bindings and call the module |
| [research/ddir/direct.py](../../research/ddir/direct.py) | Drops three PARTS, then appends its own file | Calls the modules it needs |
| research/ddir/probes.py and ephemeral.py | `split("let jobs = line")`, and renames an output | Swap the `assign` call, and read the module output |
| research/ddir/guards.ddp | Copies guards and the resolver | A harness over `resolve` |
| [waits.ddp](../../src/mz_workflows/runtime/waits.ddp) | Its own copy of the cardinality veto | Prepend `lib.ddp` |

`engine.program()` keeps the single `limit WORKERS` substitution. `PARTS` becomes `types, lib, <modules>, engine`. Order no longer matters, because modules name all their inputs. Keep the existing test that compares `INPUTS` with the program text. Add a test that every `TAILS` and `LOOKUPS` name is a root `output`.

## Implementation sequence

Each step is a separate commit. Every step must keep the engine's behaviour unchanged.

**Gate for every step.**

1. `ddir-plan` succeeds on `program(4)`. Its plan report shows no new arrangements and no change of a `reuse arrangement` read to a `build`. Regions share arrangements across their boundary since upstream #1144 and #1145. Confirm that on our program rather than assuming it. Save the baseline report from the commit before step 1.
2. Run each `tests/ddir` and `research/ddir` test file, one at a time, with `MZ_REQUIRED=1`. The serial oracles in test_resolver and test_assignment must give identical verdicts.
3. Run `uv run ruff format .`, `uv run ty check`, `uv run ruff check .` and `git diff --check`.
4. A step makes no semantic change, so it leaves `formal/` unchanged. If a step does change behaviour, revert the step. Never adjust the formal model to fit a refactor.

### Steps

- [ ] **1. Library and the first two users.** Add `lib.ddp` with `retain`, `replace` and `reach`. Port nodes `reach`, graph `walk` and the four `retain` copies in nodes and receipts. This step tests the gate on the hottest state.
- [ ] **2. Resolver and guards as functions.** Write `resolve` and `guard_checks`. Move `revisions` and both pulses to the shell. Rewrite research/ddir/guards.ddp and test_resolver as harnesses. This step tests the harness pattern.
- [ ] **3. Assignment.** Use `rank` and `pair`. Swap research/ddir/probes.py's recursive matcher with a different call instead of string splicing.
- [ ] **4. Validation and intake.** Add `unique`, `duplicates` and `attach`. Write one function per check, and make `invalid_stream` a union of calls. Share the veto with waits.ddp.
- [ ] **5. Admission, allocations, budgets and providers.** Add `split`, `auction` and `stamp`. Split admission around `resolution_time`, `admit` and each `sum`. Move each `sum` in allocations and budgets to the shell.
- [ ] **6. The shell.** Move every remaining root-level `let` into a module. `engine.ddp` then contains only inputs, vars, time operators, calls and outputs. Delete the string surgery in tests and research. Update CLAUDE.md's DDP guidance: each module file is still a walkthrough with examples, and its function signatures carry the row shapes.
- [ ] **7. Measure.** Compare the plan report, the [retention probe](../../scripts/ddir_retention.py) and the [evaluation](../ddir-evaluation.md) workloads with the baseline. Record DDP line counts per file before and after.

## Upstream requests

These are not needed for the plan. Each one would move more code out of the shell.

- Allow `lift` and `delay` in a function when it declares a time requirement. The change-time pulse and expiry could then become library functions.
- Allow the built-in `sum` inside a function. It uses `lift` only to hand `join_function` each row's own time, so it does not depend on the caller's time order. This would keep the admission and accounting modules whole.
- Scalar or literal function parameters, for `limit WORKERS`.
- An `include` or `use` statement, which would replace concatenation in Python.

## Risks

- **Plan regressions.** A region boundary might stop an arrangement from being shared or an invariant from being hoisted. The plan-report gate catches this. Keep the code inline wherever the gate fails.
- **The feature is experimental.** Pin the vendored commit. Keep functions simple: no nested generic calls in the hot path until step 7 shows they cost nothing.
- **Readability.** A function that is too generic hides the walkthrough. Keep worked examples next to each call site, not only inside `lib.ddp`.
- **Missing test coverage.** Materialize-backed tests are skipped without Materialize. Run every step with `MZ_REQUIRED=1` against a live instance before it lands.

## Survey method

On 2026-12-18 we read all 17 engine files and waits.ddp. We grouped repeated operator shapes, and checked each restriction against `interactive/src/lower/functions.rs` and probe programs. The vendored server's own tests pass. Every `tests/ddir` and `research/ddir` file passes on 8f78e9b6. The Materialize-backed cases were skipped because no Materialize was reachable.
