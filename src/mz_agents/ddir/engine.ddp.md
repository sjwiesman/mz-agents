# The mz-agents engine, as a ddir program

This file is the engine. It is a literate program: the prose explains, and the fenced `ddp` blocks are the
program. `mz_agents.ddir.engine.program` keeps the `ddp` blocks and blanks every other line, so line N of
what the server loads is line N of this file, and a parse error points here. Blocks fenced as anything
else (`text`, `mermaid`) are illustration and never run.

To change the engine, edit a `ddp` block and the prose around it together. To see the bare program:

```text
python -m mz_agents.ddir.engine
```

## Contents

1. [What the program decides](#1-what-the-program-decides)
2. [How to read ddir](#2-how-to-read-ddir)
3. [Inputs: what the runtime records](#3-inputs-what-the-runtime-records)
4. [Which runs speak for a case](#4-which-runs-speak-for-a-case)
5. [Seals](#5-seals)
6. [Scopes: where a read or declaration was made](#6-scopes-where-a-read-or-declaration-was-made)
7. [The state of each effect](#7-the-state-of-each-effect)
8. [Voided steps](#8-voided-steps)
9. [Reached steps](#9-reached-steps)
10. [What each case owns](#10-what-each-case-owns)
11. [Which cases exist](#11-which-cases-exist)
12. [The latest run: live reads and live declarations](#12-the-latest-run-live-reads-and-live-declarations)
13. [`current`: the value of every key](#13-current-the-value-of-every-key)
14. [Rollback](#14-rollback)
15. [Settled cases](#15-settled-cases)
16. [The gate](#16-the-gate)
17. [Orphans and what a case may undo](#17-orphans-and-what-a-case-may-undo)
18. [Admission](#18-admission)
19. [Sealing](#19-sealing)
20. [Which cases are due](#20-which-cases-are-due)
21. [Open tool calls](#21-open-tool-calls)
22. [Approvals](#22-approvals)
23. [Case results](#23-case-results)

## 1. What the program decides

The runtime records facts: a run happened and read these keys, a tool answered, an effect was attempted.
It decides nothing. This program turns the facts into every decision, and the runtime acts on the rows
the program outputs. The program is a dataflow, so each output is kept up to date as facts arrive and as
time passes.

It is the slice of the Materialize engine's views (`runtime/sql/views`) that decides cases, runs and
reads, steps, children, approvals, tool calls, events, loops, effects, the gate's predicates, undo,
revisit and hold handlers, and seals. Rollouts and maintenance are not here.

The words used below (case, run, key, owned, held, settled, sealed, orphan) are the ones the
[glossary](../../../docs/guide/concepts/glossary.md) defines. The sections follow the dependencies from
facts to decisions:

```mermaid
flowchart TD
    runs[runs] --> owning["§4 owning runs"]
    seals[seals] --> sealstate["§5 seal state"]
    outbox[outbox] --> effects["§7 effect state"]
    effects --> voided["§8 voided"]
    sealstate --> voided
    owning --> reached["§9 reached steps"]
    voided --> reached
    reached --> decls["§10 declarations each case owns"]
    owning --> decls
    decls --> cases["§11 cases"]
    effects --> cases
    cases --> live["§12 live reads and declarations"]
    live --> current["§13 current"]
    effects --> current
    current --> rollback["§14 rollback"]
    live --> rollback
    rollback --> settled["§15 unsettled"]
    decls --> settled
    rollback --> gate["§16 the gate: eligible"]
    settled --> gate
    live --> gate
    gate --> admitted["§18 admitted"]
    settled --> sealing["§19 sealing, sealed"]
    rollback --> sealing
    rollback --> due["§20 due"]
    current --> calls["§21 open_calls"]
    current --> approvals["§22 approvals"]
    settled --> approvals
```

These are the outputs. Each is a collection of `key -> value` rows.

| Output | Row | Meaning | Section |
|---|---|---|---|
| `cases` | `(workflow, case) -> (by seal, parent workflow, parent case, input key, input value)` | The cases that exist. | [11](#11-which-cases-exist) |
| `voided` | `(workflow, case, scope) -> ()` | Sealed steps and iterations an automatic undo voided. | [8](#8-voided-steps) |
| `current` | `key -> value` | Every key's committed value. Runs read it. | [13](#13-current-the-value-of-every-key) |
| `rollback` | `run -> ()` | Runs with a live read that no longer matches `current`. | [14](#14-rollback) |
| `unsettled` | `(workflow, case) -> ()` | Cases whose parent has not settled them. | [15](#15-settled-cases) |
| `versions` | `(effect, action, key) -> ready_at` | The effects valid runs want. | [16](#16-the-gate) |
| `eligible` | `(action, key) -> effect` | The effect the gate may send for a business key. The runtime's effect queue. | [16](#16-the-gate) |
| `effect_state` | `effect -> (action, key, state, outcome key, outcome value, at, compensates, auto)` | Each effect's newest outbox row. | [7](#7-the-state-of-each-effect) |
| `orphans` | `effect -> state` | Effects past the gate that no existing case owns. | [17](#17-orphans-and-what-a-case-may-undo) |
| `undoable` | `(workflow, case, effect) -> at` | What `ctx.undo()` may undo for a case. | [17](#17-orphans-and-what-a-case-may-undo) |
| `admitted` | `request -> ()` | The admission requests that won. | [18](#18-admission) |
| `sealing` | `(workflow, case, scope) -> run` | What may be sealed now. The runtime's seal queue. | [19](#19-sealing) |
| `sealed` | `request -> ()` | The seal requests that won. | [19](#19-sealing) |
| `due` | `(workflow, case) -> reason` | Cases that need a run. The runtime's invoke queue. | [20](#20-which-cases-are-due) |
| `open_calls` | `fingerprint -> workflow` | Tool requests to send. The runtime's call queue. | [21](#21-open-tool-calls) |
| `approvals` | `fingerprint -> (workflow, case)` | Requests waiting on a person. | [22](#22-approvals) |
| `case_results` | `(workflow, case) -> (status, run)` | Cases that finished or failed. | [23](#23-case-results) |

Four of them loop back. The runtime builds the JSON inputs of undo, hold and revisit cases, and the
`undoable:` keys, from `cases`, `orphans`, `voided` and `undoable`, and feeds them back through the
`values` input one epoch later. The program holds only integers and cannot build JSON itself.

## 2. How to read ddir

ddir is a small language for differential dataflows. Its reference is the header of
`interactive/src/parse/pipe.rs` in differential-dataflow's `master-next` branch. This is what the engine
uses.

**Rows.** Every collection holds rows of the shape `(key, value)`, each a tuple. `((int, int), ())` is a
two-field key with an empty value. A collection is a multiset: a row can be present more than once.

**Pipelines.** `a | op | op` pipes a collection through operators. Each operator's per-row logic is a
lambda, `(pattern -> result)`. `_` in a pattern ignores a field.

| Operator | What it does |
|---|---|
| `map((k, v) -> (k2, v2))` | Reshapes each row. Most of the program is `map`s that move a field into the key for the next join. |
| `filter((k, v) -> test)` | Keeps the rows whose test is not 0. |
| `join(other, (k, v, v2) -> (k2, v2))` | Pairs each row with the rows of `other` that have the same key. |
| `flatmap((k, v) -> list)` | Replaces each row with a list of rows. |
| `min` | Keeps, per key, the smallest value. Tuples compare field by field. |
| `distinct` | Keeps each row once. |
| `reduce((k, vals) -> list)` | Replaces each key's values with what the lambda returns. `vals` is a list of `(value, count)`. |
| `delay((k, v) -> t)` | Holds each row back until epoch `t`. |
| `a + b`, `a - b` | Adds two multisets, or subtracts one from the other. |

`+` and `-` are stages like `| op`: each applies to everything on its left. `a - b | map(f)` is
`(a - b) | map(f)`.

**Expressions are postfix.** The arguments come first and the verb last. `(a, b) eq` is `a = b`, and
`x neg` is `-x`. The verbs here are `eq ne lt gt ge` (tests, giving 1 or 0), `and or`, `add sub mul neg`,
`(test, then, else) select`, `len`, `head`, `enlist` (a one-element list), and `map` and `fold_add` over a
list (apply a lambda to each element, then sum). `.0` and `.1` pick a field of a tuple. So this test reads "`n` is not `o`, and `st` is 3":

```text
((n, o) ne, (st, 3) eq) and
```

**Recursion.** A block `name: { ... }` defines collections in terms of themselves. Inside it, `set x = ...`
gives the next round's value of `x`, starting from empty, and the rounds repeat until nothing changes.
Outside it, `name::x` is the result. The engine has three such blocks: `reaching` (§9), `existing` (§11)
and `settling` (§15).

**Order.** Within a scope the order of statements does not matter to ddir. The order here is for the
reader.

### Four idioms

The program says a few things again and again. Learn these four and most lines read at a glance.

**"The rows of `a` with no match in `b`."** ddir has no anti-join, so the program subtracts the matches
from `a`. This is the most common line in the file. `b` must hold each key once, or a row is subtracted
twice, which is why so many collections end in `| distinct`.

```text
let a_without_b = a - (a | join(b, (k, v, ()) -> (k, v)));
```

**"The newest row per key."** `min` keeps the smallest value, so the program negates the field it wants
the largest of, puts it first, takes `min`, and negates it back.

```text
let newest = rows | map((k, (at, x)) -> (k, (at neg, x))) | min | map((k, (nat, x)) -> (k, (nat neg, x)));
```

**"Present from epoch `t` on."** `delay` holds a row back until epoch `t`. It is how a deadline fires
with no timer: the row was always in the dataflow and becomes visible when time reaches it. Subtracting
the delayed copy gives the opposite, a row present only until `t`.

```text
let from_t  = rows | delay((_, (t)) -> (t));
let until_t = rows - (rows | delay((_, (t)) -> (t)));
```

**"One row per enclosing scope."** A read or declaration carries the list of scopes it was made in.
`cap_list map` pairs the row's fields with each element of the list, and `flatmap` emits one row for
each.

```text
rows | flatmap((k, (chain)) -> (k, chain) cap_list map ((k, s) -> ((k, s), ())))
```

### Integers and codes

Every name and JSON value is an integer (`mz_agents.ddir.codec`): equal text, equal integer. 0 stands
for SQL NULL. The runtime computes every key and value a view outputs when it writes the row the view
reads it from, so no view builds text.

Times are epochs. A row delayed to epoch `t` is present from `t` on, as `mz_now() >= t` is.

| Code | Values |
|---|---|
| Run status | 1 done, 2 pending, 3 failed |
| Request kind | 1 tool, 2 person |
| Declaration kind | 1 effect, 2 child |
| Outbox state | 2 attempting, 3 confirmed, 4 failed, 5 unknown, 6 compensated |

The loader replaces five placeholders with integers before the program is installed:

| Placeholder | Stands for |
|---|---|
| `@CASE@` | The scope of a case seal. |
| `@STAR@` | The action `*` of a pause on every action. |
| `@FALSE@` | The JSON value `false`: a hold check's verdict that clears its effect. |
| `@SUPERSEDED@` | The value of a superseded effect's `outcome:` key. |
| `@TIMED_OUT@` | The value of a race lost to its deadline. |

## 3. Inputs: what the runtime records

Each input is one of the engine's tables. The runtime is the only writer.

### Workflows, runs, and what a run did

`workflows` holds the registered workflows. `runs` holds one row per run. A run's reads and declarations
each carry a **scope chain**: the step or iteration they were made in, with every scope enclosing it.
`scopes_done` lists the steps and iterations that ended in a run.

| Input | Row |
|---|---|
| `runs` | `run -> (workflow, case, version, status, finished, at, output)` |
| `reads` | `(run, key, scope) -> (value seen or 0 when absent, deadline or 0, the value of a fired after: key, the raced key of a race: read or 0, scope chain)` |
| `decls` | `(run, kind, id) -> (payload of four fields, scope chain)` |
| `scopes_done` | `(run, scope) -> (the iteration before it, or 0)` |

A declaration's payload depends on its kind. For an effect, `id` is the effect ID and the payload is
`(action, key, ready_at, the key of its outcome)`. For a child, `id` is the child and the payload is
`(workflow, case, input key, input value)`.

```ddp
let workflows = input "workflows" : ((int), ());
let runs = input "runs" : ((int), (int, int, int, int, int, int, int));
let reads = input "reads" : ((int, int, int), (int, int, int, int, List(int)));
let decls = input "decls" : ((int, int, int), (int, int, int, int, List(int)));
let scopes_done = input "scopes_done" : ((int, int), (int));
```

### Requests and answers

A request is a tool call or a question to a person, named by its fingerprint. Its answer lands under its
result key.

| Input | Row |
|---|---|
| `requests` | `fingerprint -> (workflow, case, kind, result key)` |
| `results` | `fingerprint -> (result key, value, at, expires_at or 0)`: tool results |
| `responses` | `fingerprint -> (result key, value, at)`: approval responses |

```ddp
let requests = input "requests" : ((int), (int, int, int, int));
let results = input "results" : ((int), (int, int, int, int));
let responses = input "responses" : ((int), (int, int, int));
```

### Where cases and row values come from

| Input | Row |
|---|---|
| `starts` | `(workflow, case) -> (input key, input value)`: cases started from code |
| `cancels` | `(workflow, case) -> ()` |
| `case_rows` | `(workflow, case) -> ()`: cases a case relation names |
| `world` | `key -> value`: user relation rows as `row:` keys |

```ddp
let starts = input "starts" : ((int, int), (int, int));
let cancels = input "cancels" : ((int, int), ());
let case_rows = input "case_rows" : ((int, int), ());
let world = input "world" : ((int), (int));
```

### Effects sent, seals written

`outbox` gets a new row each time an effect changes state. `seals` gets a row when a case, step or
iteration is sealed. The case seal's key is `result:case:`.

| Input | Row |
|---|---|
| `outbox` | `effect -> (action, key, state, at, outcome key, outcome value, the effect it compensates or 0, 1 when an undo or revisit case declared it)` |
| `seals` | `(workflow, case, scope) -> (run, at, sealed: key, its value, the checkpoint: key of an iteration's loop or 0, the iteration before it or 0, its sealed: key's value once voided, scope chain)` |
| `values` | `key -> (since, value)`: values the runtime keeps from rows only it writes: `events:`, `events_since:` and `checkpoint:` keys, and the JSON it builds from this program's outputs |
| `failures` | `run -> (result:case: key, value)` of a run that failed |

```ddp
let outbox = input "outbox" : ((int), (int, int, int, int, int, int, int, int));
let seals = input "seals" : ((int, int, int), (int, int, int, int, int, int, int, List(int)));
let values = input "values" : ((int), (int, int));
let failures = input "failures" : ((int), (int, int));
```

### What the manifests declare

These come from the workflows' and actions' declarations, not from anything that happened.

| Input | Row |
|---|---|
| `budgets` | `action -> (rate count or 0, rate window in epochs, value limit or -1, value window in epochs)` |
| `first_actions` | `action -> ()`: the actions whose conflicts go to the version ready first |
| `effect_values` | `effect -> value`: the declared value times 1000, as an integer |

```ddp
let budgets = input "budgets" : ((int), (int, int, int, int));
let first_actions = input "first_actions" : ((int), ());
let effect_values = input "effect_values" : ((int), (int));
```

### What operators do

| Input | Row |
|---|---|
| `pauses` | `(workflow or 0 for any, action or @STAR@ for any) -> ()` |
| `resolutions` | `(action, key) -> (at, chosen effect)`: conflict resolutions |

```ddp
let pauses = input "pauses" : ((int, int), ());
let resolutions = input "resolutions" : ((int, int), (int, int));
```

### Undo, hold and revisit handlers

Also from the manifests.

| Input | Row |
|---|---|
| `undo_actions` | `action -> its undo workflow`, for each action that declares an undo |
| `hold_actions` | `action -> its hold workflow`, for each action with a hold check |
| `revisit_handlers` | `workflow -> its revisit handler` |
| `effect_compensates` | `compensating effect -> the effect it compensates` |

```ddp
let undo_actions = input "undo_actions" : ((int), (int));
let hold_actions = input "hold_actions" : ((int), (int));
let revisit_handlers = input "revisit_handlers" : ((int), (int));
let effect_compensates = input "effect_compensates" : ((int), (int));
```

### Requests to admit and to seal

The runtime does not send an effect or write a seal on its own reading of `eligible` or `sealing`. It
writes a request, and the program grants it or not (§18, §19).

| Input | Row |
|---|---|
| `admit_requests` | `request -> (effect, action, key)` |
| `seal_requests` | `request -> (workflow, case, scope, run)` |

```ddp
let admit_requests = input "admit_requests" : ((int), (int, int, int));
let seal_requests = input "seal_requests" : ((int), (int, int, int, int));
```

## 4. Which runs speak for a case

A case is run many times. This section picks the runs that count. See
[Ownership](../../../docs/guide/concepts/ownership.md#what-a-case-owns).

`newest` is each case's newest run: a newer version wins, and of two runs of one version, the larger
run. It uses the newest-row idiom, so `by_case` holds the version and run negated. `done_ver` is the
version of the case's newest done run.

- `by_case`: `(workflow, case) -> (-version, -run, status, finished, at)`
- `newest`: `(workflow, case) -> (version, run, status, finished, at)`
- `done_ver`: `(workflow, case) -> version`

```ddp
let by_case = runs | map(((run), (wf, case, ver, st, fin, at, out)) -> ((wf, case), (ver neg, run neg, st, fin, at)));
let newest = by_case | min
           | map(((wf, case), (nv, nr, st, fin, at)) -> ((wf, case), (nv neg, nr neg, st, fin, at)));
let done_ver = by_case | filter((_, (_, _, st, _, _)) -> (st, 1) eq) | min
             | map(((wf, case), (nv, _, _, _, _)) -> ((wf, case), (nv neg)));
```

The **owning runs** of a case are its newest run and, while that run is not done, every run since the
newest done one. A pending or failed newest run has not thought the case through, so the runs before it
keep their say.

`nd` puts the newest run next to the newest done version, with 0 when no run is done. `nd_none` is the
no-match idiom: the cases with no done run.

```ddp
let nd_with = newest | join(done_ver, ((wf, case), (v, r, st, fin, at), (dv)) -> ((wf, case), (v, r, st, dv)));
let nd_none = (newest | map((c, (v, r, st, fin, at)) -> (c, (v, r, st))))
            - (newest | join(done_ver, (c, (v, r, st, fin, at), (dv)) -> (c, (v, r, st))));
let nd = nd_with + (nd_none | map((c, (v, r, st)) -> (c, (v, r, st, 0))));
```

`owning` joins every run of a case with `nd` and keeps the run when it is the newest, or when the newest
is not done and the run's version is at least the newest done version. `by_case` holds the version and
run negated, so both are flipped back before the comparison.

Each owning run also gets a `held` flag. It is 0 for the newest run when that run did not fail, and 1
for every other owning run. What a held run declares is still owned, but nothing new happens on its
word.

- `owning`: `run -> (workflow, case, version, held)`

```ddp
let owning = by_case | join(nd, ((wf, case), (rv, rr, rst, rfin, rat), (nv, nr, nst, dv)) ->
                 ((wf, case), (rr neg, rv neg, nr, nst, dv)))
           | filter((_, (r, rv, nr, nst, dv)) -> ((r, nr) eq, ((nst, 1) ne, (rv, dv) ge) and) or)
           | map(((wf, case), (r, rv, nr, nst, dv)) -> ((r), (wf, case, rv, (1, ((r, nr) eq, (nst, 3) ne) and) sub)));
```

## 5. Seals

A seal fixes a result: of a whole case, or of one step or iteration. See
[Acceptance and seals](../../../docs/guide/concepts/acceptance-and-seals.md).

There is one sealed row per case and scope. If two were written, the earliest wins, which is what `min`
over a value that starts with `at` gives. The seal's fields are split in two so that most of the program
carries only the first four.

- `seal_full`: `(workflow, case, scope) -> (at, run, sealed key, value, loop checkpoint key, previous iteration)`
- `seal_extra`: `(workflow, case, scope) -> (voided value, scope chain)`
- `seal_state`: `(workflow, case, scope) -> (at, run, sealed key, value)`

```ddp
let seal_full = seals | map(((wf, case, sc), (run, at, k, v, lp, prev, vv, chain)) -> ((wf, case, sc), (at, run, k, v, lp, prev))) | min;
let seal_extra = seals | map(((wf, case, sc), (run, at, k, v, lp, prev, vv, chain)) -> ((wf, case, sc), (vv, chain))) | min;
let seal_state = seal_full | map((c, (at, run, k, v, lp, prev)) -> (c, (at, run, k, v)));
```

A seal with the scope `@CASE@` finishes its case. Every other seal is a step or iteration seal.

- `finished`: `(workflow, case) -> (run, result key, value)`
- `step_seals`: the rows of `seal_state` for steps and iterations
- `finished_cases`: `(workflow, case) -> ()`

```ddp
let finished = seal_state | filter(((_, _, sc), _) -> (sc, @CASE@) eq)
             | map(((wf, case, _), (at, run, k, v)) -> ((wf, case), (run, k, v)));
let step_seals = seal_state | filter(((_, _, sc), _) -> (sc, @CASE@) ne);
let finished_cases = finished | map((c, _) -> (c, ()));
```

## 6. Scopes: where a read or declaration was made

Many questions below are "what did this run read, or declare, inside this step?". A step can hold other
steps, so "inside" includes every depth. These two collections answer it with one join: they list each
read and declaration once under every scope that encloses it, outermost included. This is the
enclosing-scope idiom.

- `read_in`: `(run, enclosing scope) -> (key, the scope the read was made in)`
- `decl_in`: `(run, enclosing scope) -> (kind, id)`

```ddp
let read_in = reads | flatmap(((run, key, sc), (val, fire, fval, ref, chain)) ->
                  ((run, key, sc), chain) cap_list map (((run, key, sc), s) -> ((run, s), (key, sc))));
let decl_in = decls | flatmap(((run, kind, id), (p1, p2, p3, p4, chain)) ->
                  ((run, kind, id), chain) cap_list map (((run, kind, id), s) -> ((run, s), (kind, id))));
```

## 7. The state of each effect

The outbox has a row for each state an effect went through. `effect_state` keeps the newest: the latest
`at`, and of two rows at one time, the larger state. It is the newest-row idiom again.

An effect has an outbox row only once the gate admitted it, so having a row means "past admission".

- `effect_state`: `effect -> (action, key, state, outcome key, outcome value, at, compensates, auto)`

```ddp
let effect_state = outbox | map(((eff), (action, key, state, at, ok, ov, comp, auto)) -> ((eff), (at neg, state neg, action, key, ok, ov, comp, auto))) | min
                 | map(((eff), (nat, ns, action, key, ok, ov, comp, auto)) -> ((eff), (action, key, ns neg, ok, ov, nat neg, comp, auto)));
```

The gate allows one write per action and business key. `claims` is the keys that are taken: every
effect with an outbox row holds its key, except a compensated one, which frees it.

- `claims`: `(action, key) -> ()`
- `compensated`: `effect -> ()`

```ddp
let claims = effect_state | filter((_, (_, _, state, _, _, _, _, _)) -> (state, 6) ne)
           | map((_, (action, key, state, ok, ov, at, comp, auto)) -> ((action, key), ())) | distinct;
let compensated = effect_state | filter((_, (_, _, state, _, _, _, _, _)) -> (state, 6) eq) | map((e, _) -> (e, ()));
```

## 8. Voided steps

A sealed step's result is fixed, and later runs read it instead of executing the step. That stops being
right when the engine itself undid an effect the step declared: the step must run again. Such a seal is
**voided**.

`auto_undone` is the effects an automatic undo reversed. A compensating effect qualifies when it is
confirmed (state 3), names the effect it compensates, and was declared by an undo or revisit case
(`auto` is 1). The effect it names must itself be compensated.

```ddp
let auto_undone = effect_state | filter((_, (_, _, state, _, _, _, comp, auto)) -> (((state, 3) eq, (comp, 0) ne) and, (auto, 1) eq) and)
                | map((_, (_, _, _, _, _, _, comp, _)) -> ((comp), ()))
                | join(compensated, (e, (), ()) -> (e, ())) | distinct;
```

`undone_in` finds every scope in which a run declared such an effect. `seal_runs` lists each step seal
under the run that sealed it. Their join is the sealed scopes whose own sealing run declared an undone
effect inside them.

```ddp
let undone_in = decl_in | filter((_, (kind, _)) -> (kind, 1) eq) | map(((run, s), (kind, eff)) -> ((eff), (run, s)))
              | join(auto_undone, ((eff), (run, s), ()) -> ((run, s), ())) | distinct;
let seal_runs = seal_state | filter(((_, _, sc), _) -> (sc, @CASE@) ne) | map(((wf, case, sc), (at, run, k, v)) -> ((run, sc), (wf, case)));
```

Voiding spreads outward. A step that encloses a voided step has a result built on it, so
`voided_under` walks each such seal's scope chain and names every enclosing scope. `voided` keeps the
ones that are sealed.

- `voided`: `(workflow, case, scope) -> ()`

```ddp
let voided_under = seal_runs | join(undone_in, ((run, sc), (wf, case), ()) -> ((wf, case, sc), ()))
                 | join(seal_extra, ((wf, case, sc), (), (vv, chain)) -> ((wf, case, sc), (chain)))
                 | flatmap(((wf, case, sc), (chain)) -> ((wf, case), chain) cap_list map (((wf, case), a) -> ((wf, case, a), ())));
let voided = voided_under | join(step_seals | map((k, _) -> (k, ())), (k, (), ()) -> (k, ())) | distinct;
output "voided" = voided;
```

`live_step_seals` is the step seals still in force.

```ddp
let live_step_seals = step_seals - (step_seals | join(voided, (k, v, ()) -> (k, v)));
```

## 9. Reached steps

A sealed step was executed by one run, perhaps long ago. Later runs do not execute it: they read its
`sealed:` key and get the result. So the effects and children the step declared are in the old run's
records, not the new run's. The case must still own them. `reached` finds the sealed steps and
iterations each case still reaches, with the run that sealed each.

A scope is reached in one of four ways:

1. An owning run read its `sealed:` key.
2. It is an iteration of a loop whose `checkpoint:` key an owning run read.
3. The run that sealed a reached scope read, inside that scope, the `sealed:` key of another scope.
4. It is the iteration before a reached one.

Rules 1 and 2 are the base, and rules 3 and 4 need recursion.

First the lookups. `seal_by_key` finds a live seal by its `sealed:` key. `owning_reads` is every key an
owning run read, with the run's `held` flag.

```ddp
let seal_by_key = live_step_seals | map(((wf, case, sc), (at, run, k, v)) -> ((wf, case, k), (sc, run)));
let owning_reads = reads | map(((run, key, sc), _) -> ((run), (key))) | distinct
                 | join(owning, ((run), (key), (wf, case, ver, held)) -> ((wf, case, key), (held)));
```

An iteration is a seal that names its loop's `checkpoint:` key. `by_checkpoint` finds a loop's
iterations by that key. A loop one of whose iterations was voided is reached through its checkpoint no
more.

```ddp
let iterations = seal_full | filter((_, (_, _, _, _, lp, _)) -> (lp, 0) ne);
let loop_voided = iterations | join(voided, (k, (at, run, kk, v, lp, prev), ()) -> (k, (lp)))
                | map(((wf, case, sc), (lp)) -> ((wf, case, lp), ())) | distinct;
let by_checkpoint_all = iterations | map(((wf, case, sc), (at, run, k, v, lp, prev)) -> ((wf, case, lp), (sc, run)));
let by_checkpoint = by_checkpoint_all - (by_checkpoint_all | join(loop_voided, (k, v, ()) -> (k, v)));
let seal_prev = seal_full | filter((_, (_, _, _, _, _, prev)) -> (prev, 0) ne)
              | map(((wf, case, sc), (at, run, k, v, lp, prev)) -> ((wf, case, prev), (sc)));
```

`reach_base` is rules 1 and 2. Each row carries the sealing run, the `held` flag of the owning run that
led here, `via` (the directly reached scope this row descends from), and `chained`. `chained` is 1 when
rule 4 applies from this row. A scope reached through its `sealed:` key chains back to the iterations
before it. The iterations of a loop reached through its checkpoint are each reached directly, so they
do not chain.

- `reach_base`: `(workflow, case, scope) -> (sealing run, held, via, chained)`

```ddp
let reach_base = (owning_reads | join(seal_by_key, ((wf, case, k), (held), (sc, run)) ->
                     ((wf, case, sc), (run, held, sc, 1))))
               + (owning_reads | join(by_checkpoint, ((wf, case, lp), (held), (sc, run)) ->
                     ((wf, case, sc), (run, held, sc, 0))));
let prev_of = seal_full | map(((wf, case, sc), (at, run, k, v, lp, prev)) -> ((wf, case, sc), (prev)))
            | filter((_, (prev)) -> (prev, 0) ne);
let seal_at = live_step_seals | map((c, (at, run, k, v)) -> (c, (run)));
```

The `reaching` block applies rules 3 and 4 until nothing new is reached. `nested` is rule 3: take what
the sealing run read inside the reached scope (`read_in`), and look each key up among the live seals.
`back` is rule 4: step from a chained row to the iteration before it, if that one is still sealed.

```ddp
reaching: {
    let from = reach | map(((wf, case, sc), (run, held, via, ch)) -> ((run, sc), (wf, case, held, via)));
    let under = from | join(read_in, ((run, sc), (wf, case, held, via), (key, rsc)) ->
                    ((wf, case, key), (held, via)));
    let nested = under | join(seal_by_key, ((wf, case, k), (held, via), (sc, run)) -> ((wf, case, sc), (run, held, via, 1)));
    let back = reach | filter((_, (_, _, _, ch)) -> (ch, 1) eq)
             | join(prev_of, ((wf, case, sc), (run, held, via, ch), (prev)) -> ((wf, case, prev), (held, via)))
             | join(seal_at, (k, (held, via), (run)) -> (k, (run, held, via, 1)));
    set reach = (reach_base + nested + back) | distinct;
}
```

A scope can be reached along several paths. `reached` keeps one row for each, preferring a path that is
not held.

- `reached`: `(workflow, case, scope) -> (sealing run, held, via)`

```ddp
let reached = reaching::reach | map((k, (run, held, via, ch)) -> (k, (held, via, run))) | min
            | map((k, (held, via, run)) -> (k, (run, held, via)));
```

## 10. What each case owns

A case owns two kinds of declarations:

- **open**: what its owning runs declared outside every sealed step, and
- **reached**: what the reached steps declared, in the runs that sealed them.

For the open ones, `decl_sealed` marks the declarations an owning run made inside a scope that is sealed
for its case, and `open_decls` is the rest, by the no-match idiom.

```ddp
let sealed_scopes = step_seals | map(((wf, case, sc), _) -> ((wf, case, sc), ()));
let decl_where = decl_in | map(((run, s), (kind, id)) -> ((run), (s, kind, id)))
                 | join(owning, ((run), (s, kind, id), (wf, case, ver, held)) -> ((wf, case, s), (run, kind, id)));
let decl_sealed = decl_where | join(sealed_scopes, (_, (run, kind, id), ()) -> ((run, kind, id), ())) | distinct;
let owning_decls = decls | map(((run, kind, id), (p1, p2, p3, p4, chain)) -> ((run), (kind, id, p1, p2, p3, p4)))
                   | join(owning, ((run), (kind, id, p1, p2, p3, p4), (wf, case, ver, held)) -> ((run, kind, id), (wf, case, ver, held, p1, p2, p3, p4)));
let open_decls = owning_decls - (owning_decls | join(decl_sealed, (k, v, ()) -> (k, v)));
```

For the reached ones, look up what each sealing run declared inside the scope it sealed. They carry
version 0.

```ddp
let reached_by_run = reached | map(((wf, case, sc), (run, held, via)) -> ((run, sc), (wf, case, held)));
let reached_decls = reached_by_run | join(decl_in, ((run, sc), (wf, case, held), (kind, id)) -> ((run, kind, id), (wf, case, held)))
                  | distinct
                  | join(decls | map((k, (p1, p2, p3, p4, chain)) -> (k, (p1, p2, p3, p4))),
                         ((run, kind, id), (wf, case, held), (p1, p2, p3, p4)) -> ((run, kind, id), (wf, case, 0, held, p1, p2, p3, p4)));
```

Several runs of a case can declare the same effect or child. `declarations` keeps one row for each: a
declaration that is not held wins, then the newest version, then the smaller run.

- `declarations`: `(workflow, case, kind, id) -> (held, run, payload)`

```ddp
let declarations = (open_decls + reached_decls)
                 | map(((run, kind, id), (wf, case, ver, held, p1, p2, p3, p4)) -> ((wf, case, kind, id), (held, ver neg, run, p1, p2, p3, p4)))
                 | min
                 | map((k, (held, nv, run, p1, p2, p3, p4)) -> (k, (held, run, p1, p2, p3, p4)));
```

## 11. Which cases exist

A case exists while a case relation names it, a start fact declares it, an existing case declares it as
a child, or it is finished. The engine also creates cases of its own: to undo an orphaned effect, to
revisit one that has no undo, and to run a hold check. A cancelled case never exists.

This needs recursion twice over. A child exists only if its parent does. And whether an effect is an
orphan depends on which cases exist, while an orphan creates a case.

First the pieces that do not recurse. `child_decls` is the children each case declares. `rooted` is the
cases that need no parent. The first field of a case's value is 1 when the row comes from a seal and 0
otherwise.

```ddp
let child_decls = declarations | filter(((_, _, kind, _), _) -> (kind, 2) eq)
                | map(((pwf, pcase, _, _), (held, run, cwf, ccase, ik, iv)) -> ((pwf, pcase), (cwf, ccase, ik, iv)));
let rooted = (case_rows | map((c, ()) -> (c, (0, 0, 0, 0, 0))))
           + (starts | map((c, (ik, iv)) -> (c, (0, 0, 0, ik, iv))))
           + (finished | map((c, _) -> (c, (1, 0, 0, 0, 0))));
```

For orphans: `effect_declarers` is the cases that ever declared each effect, in any run. `past_gate` is
the effects that may be orphaned: attempting or confirmed, and not themselves compensating another.
`decl_effects` is the effects each case owns.

```ddp
let effect_declarers = decls | filter(((_, kind, _), _) -> (kind, 1) eq) | map(((run, kind, eff), _) -> ((run), (eff)))
                     | join(runs, ((run), (eff), (wf, case, _, _, _, _, _)) -> ((eff), (wf, case))) | distinct;
let past_gate = effect_state | filter((_, (_, _, state, _, _, _, comp, _)) -> (((state, 2) eq, (state, 3) eq) or, (comp, 0) eq) and)
              | map((e, (action, key, state, ok, ov, at, comp, auto)) -> (e, (action, state, at)));
let decl_effects = declarations | filter(((_, _, kind, _), _) -> (kind, 1) eq) | map(((wf, case, _, eff), _) -> ((wf, case), (eff)));
```

For hold checks: `hold_decls` is the effects a case declares, not held, whose action has a hold check.
`hold_open` is those with no outbox row yet.

```ddp
let hold_decls = declarations | filter(((_, _, kind, _), (held, _, _, _, _, _)) -> ((kind, 1) eq, (held, 0) eq) and)
               | map(((wf, case, _, eff), (held, run, action, key, ready, ok)) -> ((action), (wf, case, eff)))
               | join(hold_actions, ((action), (wf, case, eff), (hwf)) -> ((eff), (wf, case, hwf)));
let hold_open = hold_decls - (hold_decls | join(effect_state, (e, v, _) -> (e, v)));
```

Now the `existing` block. `found` is the cases found so far, and each round adds the cases they give
rise to.

**Children.** A child declared by a case that exists.

**Orphans.** An effect past the gate that no existing case owns.

**Undo cases.** An orphan whose action declares an undo gets a case of its undo workflow, keyed by the
effect, once the orphan is confirmed. Orphans that one case declared are undone newest confirmed first.
`waiting` is the orphans that must wait: orphan `o` waits while a sibling `n` is not yet confirmed, or
was confirmed later, or at the same time with a larger ID.

**Revisit cases.** Every other orphan goes to the revisit handler of its declaring case's workflow. The
handler's case has the declaring case's ID.

**Hold cases.** One hold check case for each effect in `hold_open` that an existing case declares, keyed
by the effect. It lasts until the effect is past the gate.

Last, `found` drops the cancelled cases.

```ddp
existing: {
    let parents = found | map((c, _) -> (c, ())) | distinct;
    let children = child_decls | join(parents, ((pwf, pcase), (cwf, ccase, ik, iv), ()) -> ((cwf, ccase), (0, pwf, pcase, ik, iv)));
    let owned_effs = decl_effects | join(parents, (c, (eff), ()) -> ((eff), ())) | distinct;
    let orphans = past_gate - (past_gate | join(owned_effs, (e, v, ()) -> (e, v)));
    let with_undo = orphans | map(((eff), (action, state, at)) -> ((action), (eff, state, at)))
                  | join(undo_actions, ((action), (eff, state, at), (uwf)) -> ((eff), (uwf, state, at)));
    let undo_by_case = with_undo | join(effect_declarers, ((eff), (uwf, state, at), (wf, case)) -> ((wf, case), (eff, state, at)));
    let waiting = undo_by_case | join(undo_by_case, (c, (o, ost, oat), (n, nst, nat)) -> ((o), (n, nst, nat, oat)))
                | filter(((o), (n, nst, nat, oat)) -> ((n, o) ne, (((nst, 3) ne, (nat, oat) gt) or, ((nat, oat) eq, (n, o) gt) and) or) and)
                | map((o, _) -> (o, ())) | distinct;
    let undo_ready = with_undo | filter((_, (_, state, _)) -> (state, 3) eq);
    let undo_cases = (undo_ready - (undo_ready | join(waiting, (e, v, ()) -> (e, v))))
                   | map(((eff), (uwf, state, at)) -> ((uwf, eff), (0, 0, 0, 0, 0)));
    let no_undo = orphans - (orphans | map(((eff), (action, state, at)) -> ((action), (eff, state, at)))
                                     | join(undo_actions, ((action), (eff, state, at), _) -> ((eff), (action, state, at))));
    let handler_cases = no_undo | join(effect_declarers, ((eff), _, (wf, case)) -> ((wf), (case)))
                      | join(revisit_handlers, ((wf), (case), (hwf)) -> ((hwf, case), (0, 0, 0, 0, 0)));
    let hold_cases = hold_open | map(((eff), (wf, case, hwf)) -> ((wf, case), (eff, hwf)))
                   | join(parents, (c, (eff, hwf), ()) -> ((hwf, eff), (0, 0, 0, 0, 0)));
    let sourced = (rooted + children + undo_cases + handler_cases + hold_cases) | distinct;
    set found = sourced - (sourced | join(cancels, (c, v, ()) -> (c, v)));
}
```

Several sources can name one case. `cases` keeps one row for each, and `min` picks it: a source other
than the seal wins, then the root, then the smallest parent and input.

- `cases`: `(workflow, case) -> (by seal, parent workflow, parent case, input key, input value)`
- `case_keys`: `(workflow, case) -> ()`

```ddp
let cases = existing::found | min;
let case_keys = cases | map((c, _) -> (c, ()));
output "cases" = cases;
```

## 12. The latest run: live reads and live declarations

§4 to §10 asked what a case owns, which looks back over several runs. What a case wants now is
narrower: it is what its newest run says.

- `latest`: `(workflow, case) -> (run, status, finished, at)`, for existing cases
- `latest_runs`: `run -> (workflow, case, status, finished)`

```ddp
let latest = newest | join(case_keys, (c, (v, r, st, fin, at), ()) -> (c, (r, st, fin, at)));
let latest_runs = latest | map(((wf, case), (r, st, fin, at)) -> ((r), (wf, case, st, fin)));
```

### Live reads

A **live read** is a read the engine still checks: a read of the latest run, until the case finishes,
except a read made in a sealed step. A sealed step's result no longer depends on what it read.

`read_sealed` marks the latest run's reads made inside a sealed scope, as `decl_sealed` did for
declarations. Then two no-match subtractions remove the reads of finished cases and the reads in sealed
steps.

- `live_reads`: `(run, key, scope) -> (workflow, case, value seen, deadline, fired value, raced key, scope chain)`

```ddp
let read_where = read_in | map(((run, s), (key, rsc)) -> ((run), (s, key, rsc)))
                 | join(latest_runs, ((run), (s, key, rsc), (wf, case, st, fin)) -> ((wf, case, s), (run, key, rsc)));
let read_sealed = read_where | join(sealed_scopes, (_, (run, key, rsc), ()) -> ((run, key, rsc), ())) | distinct;
let latest_reads = reads | map(((run, key, sc), (val, fire, fval, ref, chain)) -> ((run), (key, sc, val, fire, fval, ref, chain)))
                   | join(latest_runs, ((run), (key, sc, val, fire, fval, ref, chain), (wf, case, st, fin)) ->
                       ((run, key, sc), (wf, case, val, fire, fval, ref, chain)));
let unfinished_reads = latest_reads
                     - (latest_reads | map(((run, key, sc), (wf, case, val, fire, fval, ref, chain)) -> ((wf, case), (run, key, sc, val, fire, fval, ref, chain)))
                                     | join(finished_cases, ((wf, case), (run, key, sc, val, fire, fval, ref, chain), ()) -> ((run, key, sc), (wf, case, val, fire, fval, ref, chain))));
let live_reads = unfinished_reads - (unfinished_reads | join(read_sealed, (k, v, ()) -> (k, v)));
```

### Live effects and children

The live declarations are the ones that can still act. They come from two places, told apart by
`fixed`:

- `fixed` 0: what the latest run declared outside sealed steps, when the run is done or pending. A
  failed run's declarations are not live.
- `fixed` 1: what the reached steps of an existing case declared. A seal fixed them, so no rollback
  takes them away.

The results:

- `live_decls`: `(run, kind, id) -> (workflow, case, fixed, payload)`
- `live_effects`: the effects among them

```ddp
let latest_decls = decls | map(((run, kind, id), (p1, p2, p3, p4, chain)) -> ((run), (kind, id, p1, p2, p3, p4)))
                   | join(latest_runs, ((run), (kind, id, p1, p2, p3, p4), (wf, case, st, fin)) ->
                       ((run, kind, id), (wf, case, st, p1, p2, p3, p4)))
                 | filter((_, (_, _, st, _, _, _, _)) -> (st, 3) ne);
let decl_where_latest = decl_in | map(((run, s), (kind, id)) -> ((run), (s, kind, id)))
                        | join(latest_runs, ((run), (s, kind, id), (wf, case, st, fin)) -> ((wf, case, s), (run, kind, id)));
let decl_sealed_latest = decl_where_latest | join(sealed_scopes, (_, (run, kind, id), ()) -> ((run, kind, id), ())) | distinct;
let open_latest = latest_decls - (latest_decls | join(decl_sealed_latest, (k, v, ()) -> (k, v)));
let live_decls = (open_latest | map((k, (wf, case, st, p1, p2, p3, p4)) -> (k, (wf, case, 0, p1, p2, p3, p4))))
               + (reached_decls | map(((run, kind, id), (wf, case, z, held, p1, p2, p3, p4)) -> ((wf, case), (run, kind, id, p1, p2, p3, p4)))
                                | join(case_keys, ((wf, case), (run, kind, id, p1, p2, p3, p4), ()) -> ((run, kind, id), (wf, case, 1, p1, p2, p3, p4))));
let live_effects = live_decls | filter(((_, kind, _), _) -> (kind, 1) eq);
```

## 13. `current`: the value of every key

A run reads keys. `current` is every key's committed value, and it is the union of everything that can
give a key a value. Each source below is shaped as `key -> (since, value)`. `since` is the epoch the
value appeared, for a key a run can race on, and 0 for the others.

### Timers

A read with a deadline that is not a race is a timer: an `after:` key. It becomes present at its
deadline with the value the read recorded for it. This is the from-epoch idiom.

```ddp
let fired = live_reads | filter((_, (_, _, _, fire, _, ref, _)) -> ((fire, 0) ne, (ref, 0) eq) and)
          | map(((run, key, sc), (wf, case, val, fire, fval, ref, chain)) -> ((key), (fire, fval))) | distinct
          | delay((_, (fire, fval)) -> (fire));
```

### Tool results and effect outcomes

`newest_results` is each tool request's newest result, with `at` negated. `effect_outcomes` gives each
effect's `outcome:` key its value once the effect is no longer attempting.

```ddp
let newest_results = results | map(((fp), (k, v, at, exp)) -> ((fp), (at neg, k, v, exp))) | min;
let effect_outcomes = effect_state | filter((_, (_, _, state, _, _, _, _, _)) -> (state, 2) ne)
                    | map((_, (action, key, state, ok, ov, at, comp, auto)) -> ((ok), (at, ov)));
```

### Superseded effects

A case can await the outcome of an effect that will never be sent, because another version already
holds its business key. Such an effect is superseded, and its `outcome:` key takes the value
`@SUPERSEDED@` so the case stops waiting.

`unstated_live` is the live effects with no outbox row.

```ddp
let unstated = live_effects | map(((run, kind, eff), (wf, case, fixed, action, key, ready, ok)) -> ((eff), (action, key, ok))) | distinct;
let unstated_live = unstated - (unstated | join(effect_state, (e, v, _) -> (e, v)));
```

There is one exception. If the effect holding the key is being compensated, the key is about to come
free, so the version waits for it instead of being superseded. An effect is **compensating** when a
live run declares an effect to compensate it, unless that compensator failed or is unknown, or when a
compensating effect for it is being sent.

- `compensating`: `effect -> ()`: the effects being compensated
- `compensating_keys`: `(action, key) -> ()`: the keys they still hold

```ddp
let live_compensators = live_effects | map(((run, kind, eff), _) -> ((eff), ())) | distinct
                      | join(effect_compensates, ((eff), (), (target)) -> ((eff), (target)));
let dead_compensators = live_compensators | join(effect_state | filter((_, (_, _, state, _, _, _, _, _)) -> ((state, 4) eq, (state, 5) eq) or),
                                                (e, (t), _) -> (e, (t)));
let in_flight = effect_state | filter((_, (_, _, state, _, _, _, comp, _)) -> ((comp, 0) ne, (state, 2) eq) and)
              | map((_, (_, _, _, _, _, _, comp, _)) -> ((comp), ()));
let compensating = ((live_compensators - dead_compensators) | map((_, (t)) -> ((t), ()))) + in_flight | distinct;
let compensating_keys = effect_state | filter((_, (_, _, state, _, _, _, _, _)) -> (state, 6) ne)
                      | join(compensating, (e, (action, key, state, ok, ov, at, comp, auto), ()) -> ((action, key), ())) | distinct;
```

So the superseded effects are the unsent live ones whose key is claimed and not about to be freed.

```ddp
let superseded = unstated_live | map((_, (action, key, ok)) -> ((action, key), (ok)))
               | join(claims, (k, (ok), ()) -> (k, (ok)));
let superseded_free = superseded - (superseded | join(compensating_keys, (k, v, ()) -> (k, v)))
                    | map((_, (ok)) -> ((ok), (0, @SUPERSEDED@)));
```

### Case results

A case's `result:case:` key gets a value when the case is sealed, or when its latest run failed and the
case is not finished.

```ddp
let failed_latest = latest | filter((_, (r, st, fin, at)) -> (st, 3) eq)
                  | map((c, (r, st, fin, at)) -> ((r), (c, at)))
                  | join(failures, ((run), (c, at), (k, v)) -> (c, (k, v, at)));
let failed_open = failed_latest - (failed_latest | join(finished_cases, (c, v, ()) -> (c, v)));
let finished_at = seal_state | filter(((_, _, sc), _) -> (sc, @CASE@) eq) | map((_, (at, run, k, v)) -> ((k), (at, v)));
```

### The union

`current_base` adds up every source, in this order:

1. user relation rows (`world`)
2. each case's input
3. tool results
4. approval responses, the newest for each request
5. fired timers
6. effect outcomes
7. superseded outcomes
8. results of finished cases
9. results of failed cases
10. `sealed:` keys of live step seals
11. `sealed:` keys of voided step seals, with their voided value
12. what the runtime keeps (`values`)

- `current_base`: `key -> (since, value)`

```ddp
let current_base = (world | map((k, (v)) -> (k, (0, v))))
                 + (cases | filter((_, (_, _, _, ik, _)) -> (ik, 0) ne) | map((_, (_, _, _, ik, iv)) -> ((ik), (0, iv))))
                 + (newest_results | map((_, (nat, k, v, exp)) -> ((k), (nat neg, v))))
                 + (responses | map(((fp), (k, v, at)) -> ((fp), (at neg, k, v))) | min | map((_, (nat, k, v)) -> ((k), (nat neg, v))))
                 + fired
                 + effect_outcomes
                 + superseded_free
                 + finished_at
                 + (failed_open | map((_, (k, v, at)) -> ((k), (at, v))))
                 + (live_step_seals | map((_, (at, run, k, v)) -> ((k), (at, v))))
                 + (step_seals | join(voided, (c, (at, run, k, v), ()) -> (c, (at, k)))
                               | join(seal_extra, (c, (at, k), (vv, chain)) -> ((k), (at, vv))))
                 + values;
```

### Races

A `race:` key races another key against a deadline. It takes the raced key's value if that value
appeared before the deadline. Otherwise it takes the timeout value once the deadline passes. A late
answer never replaces a timeout: `race_won` tests `since` against the deadline, not the present time,
so its answer for a given value never changes.

This is what `since` is for. A value with `since` 0 cannot win a race.

- `races`: `raced key -> (race key, deadline)`
- `race_won`: `race key -> value`
- `race_out`: `race key -> @TIMED_OUT@`

```ddp
let races = live_reads | filter((_, (_, _, _, _, _, ref, _)) -> (ref, 0) ne)
          | map(((run, key, sc), (wf, case, val, fire, fval, ref, chain)) -> ((ref), (key, fire))) | distinct;
let race_won = races | join(current_base, ((ref), (key, fire), (since, v)) -> ((key), (fire, since, v)))
             | filter((_, (fire, since, v)) -> ((since, 0) ne, (since, fire) lt) and)
             | map((k, (fire, since, v)) -> (k, (v)));
let race_lost = races | map(((ref), (key, fire)) -> ((key), (fire)))
              | delay((_, (fire)) -> (fire));
let race_out = race_lost - (race_lost | join(race_won, (k, (fire), _) -> (k, (fire))))
             | map((k, _) -> (k, (@TIMED_OUT@)));
```

`current` drops `since` and adds the races.

- `current`: `key -> value`

```ddp
let current = (current_base | map((k, (since, v)) -> (k, (v)))) + race_won + race_out;
output "current" = current;
```

## 14. Rollback

A run is valid while every value it recorded still matches `current`. When one differs, the run is
**rolled back**. Nothing is reversed: the case runs again (§20). See
[Reacting to change](../../../docs/guide/concepts/reacting-to-change.md).

A live read is **stale** in one of two ways:

- `differ`: the key has a current value, and it is not the value the read saw. This covers a key that
  was absent when read (value 0) and is present now.
- `missing`: the key has no current value, and the read saw one.

- `stale`: `(run, key, scope) -> (workflow, case, scope chain)`
- `rollback`: `run -> ()`

```ddp
let lr = live_reads | map(((run, key, sc), (wf, case, val, fire, fval, ref, chain)) -> ((key), (run, sc, val, wf, case, chain)));
let seen = lr | join(current, ((key), (run, sc, val, wf, case, chain), (cur)) -> ((run, key, sc), (val, cur, wf, case, chain)));
let differ = seen | filter((_, (val, cur, _, _, _)) -> (val, cur) ne)
           | map((k, (val, cur, wf, case, chain)) -> (k, (wf, case, chain)));
let lr_keyed = lr | map(((key), (run, sc, val, wf, case, chain)) -> ((run, key, sc), (val, wf, case, chain)));
let unseen = lr_keyed - (lr_keyed | join(seen, (k, v, _) -> (k, v)));
let missing = unseen | filter((_, (val, _, _, _)) -> (val, 0) ne) | map((k, (val, wf, case, chain)) -> (k, (wf, case, chain)));
let stale = differ + missing;
let rollback = stale | map(((run, _, _), _) -> ((run), ())) | distinct;
output "rollback" = rollback;
```

## 15. Settled cases

A child that exists may still commit nothing. Its parent may be about to change its mind. A case is
**settled** when it is a root, or finished, or a child declared by the latest run of a settled parent,
where that run neither failed nor is rolled back. See
[Ownership](../../../docs/guide/concepts/ownership.md#settled).

`owned` is the declarations of the cases that exist. `good_children` is the child declarations that
settle a child: not held, so declared by a newest run that did not fail, and that run is not rolled
back.

```ddp
let owned = declarations | map(((wf, case, kind, id), v) -> ((wf, case), (kind, id, v)))
            | join(case_keys, ((wf, case), (kind, id, v), ()) -> ((wf, case, kind, id), v));
let owned_children = owned | filter(((_, _, kind, _), (held, _, _, _, _, _)) -> ((kind, 2) eq, (held, 0) eq) and)
                   | map(((pwf, pcase, _, _), (_, run, cwf, ccase, _, _)) -> ((run), (pwf, pcase, cwf, ccase)));
let good_children = owned_children - (owned_children | join(rollback, (r, v, ()) -> (r, v)))
                  | map((_, (pwf, pcase, cwf, ccase)) -> ((pwf, pcase), (cwf, ccase)));
let roots = cases | filter((_, (_, pwf, _, _, _)) -> (pwf, 0) eq) | map((c, _) -> (c, ()));
```

The `settling` block walks down from the roots. A root or finished case is settled, and each round
settles the good children of the settled cases.

- `unsettled`: `(workflow, case) -> ()`

```ddp
settling: {
    let more = good_children | join(settled, (_, (cwf, ccase), ()) -> ((cwf, ccase), ()));
    set settled = (roots + finished_cases + more) | distinct;
}
let unsettled = case_keys - (case_keys | join(settling::settled, (c, (), ()) -> (c, ())));
output "unsettled" = unsettled;
```

## 16. The gate

The gate decides which effects may be sent. It allows one write per action and business key. See
[Effects](../../../docs/guide/concepts/effects.md#the-gate).

An effect passes when all of this holds. Each line is a step below.

1. A valid run wants it: it is a **version**.
2. It is the **candidate** for its key, or one of them.
3. It is not **blocked**: not paused, not over budget, not on hold.
4. Its settle window has passed: it is **ripe**.
5. Some settled case wants it through a run that stands: it is not **held**.
6. No other candidate wants the same key: it is not **conflicted**.
7. No effect already holds the key: it is not **claimed**.

### Versions: what valid runs want

`valid` is the live effects, less the ones a rolled-back run declared. A `fixed` effect comes from a
sealed step and stays whatever happens to the run.

A **version** is an effect a valid run wants that was not compensated. If several runs declare it, it
is ready at the earliest `ready_at`.

- `valid`: `run -> (fixed, effect, action, key, ready_at, workflow)`
- `versions`: `(effect, action, key) -> ready_at`

```ddp
let valid_effects = live_effects | map(((run, kind, eff), (wf, case, fixed, action, key, ready, ok)) -> ((run), (fixed, eff, action, key, ready, wf)));
let valid = valid_effects - (valid_effects | filter((_, (fixed, _, _, _, _, _)) -> (fixed, 0) eq) | join(rollback, (r, v, ()) -> (r, v)));
let wanted_versions = valid | map((_, (fixed, eff, action, key, ready, wf)) -> ((eff), (action, key, ready)));
let versions = wanted_versions - (wanted_versions | join(compensated, (e, v, ()) -> (e, v)))
             | map(((eff), (action, key, ready)) -> ((eff, action, key), (ready))) | min;
output "versions" = versions;
```

### Candidates: which version of a key

Two versions of one business key cannot both be written. The candidates for a key are:

- the version an operator chose most recently, when the key has a resolution (`chosen`),
- else, for an action whose conflicts go to the first, the version ready first (`firsts`),
- else every version (`plain`).

- `candidates`: `(effect, action, key) -> ready_at`

```ddp
let res_newest = resolutions | map((k, (at, eff)) -> (k, (at neg, eff))) | min | map((k, (nat, eff)) -> (k, (eff)));
let v_by_key = versions | map(((eff, action, key), (ready)) -> ((action, key), (eff, ready)));
let chosen = v_by_key | join(res_newest, (k, (eff, ready), (pick)) -> (k, (eff, ready, pick)))
           | filter((_, (eff, _, pick)) -> (eff, pick) eq) | map((k, (eff, ready, pick)) -> (k, (eff, ready)));
let unresolved = v_by_key - (v_by_key | join(res_newest | map((k, _) -> (k, ())), (k, v, ()) -> (k, v)));
let by_action = unresolved | map(((action, key), (eff, ready)) -> ((action), (key, eff, ready)));
let firsts = by_action | join(first_actions, ((action), (key, eff, ready), ()) -> ((action, key), (ready, eff)))
           | min | map((k, (ready, eff)) -> (k, (eff, ready)));
let plain = unresolved - (by_action | join(first_actions, ((action), (key, eff, ready), ()) -> ((action, key), (eff, ready))));
let candidates = (chosen + firsts + plain) | map(((action, key), (eff, ready)) -> ((eff, action, key), (ready)));
```

A key with more than one candidate is **conflicted**, and nothing is sent for it until an operator
resolves it. The `reduce` counts each key's candidates.

```ddp
let per_key = candidates | map(((eff, action, key), _) -> ((action, key), (eff)))
              | reduce((_, vals) -> ((vals len), 1) enlist);
let conflicted = per_key | filter((_, (n)) -> (n, 1) gt) | map((k, _) -> (k, ()));
```

### Held effects

An effect is **held** when every case that owns it holds it, or when only unsettled cases own it. Put
the other way round, as the code does: an effect is `firm` when some settled case owns it and does not
hold it, and `held_effects` is every owned effect that is not firm.

```ddp
let owned_effects = owned | filter(((_, _, kind, _), _) -> (kind, 1) eq)
                  | map(((wf, case, _, eff), (held, _, _, _, _, _)) -> ((wf, case), (eff, held)));
let unsettled_owned = owned_effects | join(unsettled, (c, (eff, held), ()) -> (c, (eff, held)));
let firm = (owned_effects - unsettled_owned) | filter((_, (eff, held)) -> (held, 0) eq) | map((_, (eff, held)) -> ((eff), ())) | distinct;
let all_owned = owned_effects | map((_, (eff, held)) -> ((eff), ())) | distinct;
let held_effects = all_owned - (all_owned | join(firm, (e, (), ()) -> (e, ())));
```

### Paused

An operator can pause an action, or every action, for one workflow or for all. An effect is paused when
a pause matches a valid declaration of it. To match both kinds of pause with one join, each effect is
listed under its own action and again under `@STAR@`.

- `paused`: `effect -> ()`

```ddp
let declared_by = valid | map((_, (fixed, eff, action, key, ready, wf)) -> ((eff), (action, wf))) | distinct;
let pause_targets = (declared_by | map(((eff), (action, wf)) -> ((action), (eff, wf))))
                  + (declared_by | map(((eff), (action, wf)) -> ((@STAR@), (eff, wf))));
let by_pause = pauses | map(((pwf, action), ()) -> ((action), (pwf)));
let paused = pause_targets | join(by_pause, ((action), (eff, wf), (pwf)) -> ((eff), (wf, pwf)))
           | filter((_, (wf, pwf)) -> ((pwf, 0) eq, (pwf, wf) eq) or) | map((e, _) -> (e, ())) | distinct;
```

### Over budget

An action can have a rate budget (at most `rc` effects per window) and a value budget (at most `vl` in
total value per window). A candidate is over budget when admitting it would pass either.

**Spend.** An effect counts as spent from its first attempt until the window after it passes.
`first_attempt` is the earliest attempting row of each effect, and `spent` adds its value, or 0 when it
has none.

```ddp
let first_attempt = outbox | filter((_, (_, _, state, _, _, _, _, _)) -> (state, 2) eq)
                  | map(((eff), (action, key, state, at, ok, ov, comp, auto)) -> ((eff), (at, action))) | min;
let valued = first_attempt | join(effect_values, ((eff), (at, action), (v)) -> ((eff), (at, action, v)));
let spent = valued + ((first_attempt - (first_attempt | join(effect_values, (e, w, _) -> (e, w))))
                      | map((e, (at, action)) -> (e, (at, action, 0))));
```

**Windows.** `rate_live` and `value_live` are the spend still inside its window. Each uses the
until-epoch idiom: the row, less a copy of itself delayed to the end of its window.

- `rate_live`: `action -> effect`
- `value_live`: `action -> (effect, value)`

```ddp
let budget_spend = spent | map(((eff), (at, action, v)) -> ((action), (eff, at, v)))
                 | join(budgets, ((action), (eff, at, v), (rc, rw, vl, vw)) -> ((action), (eff, v, at, rc, rw, vl, vw)));
let rate_spend = budget_spend | filter((_, (_, _, _, rc, _, _, _)) -> (rc, 0) gt)
               | map((a, (eff, v, at, rc, rw, vl, vw)) -> (a, (eff, (at, rw) add)));
let rate_live = (rate_spend - (rate_spend | delay((_, (eff, until)) -> (until)))) | map((a, (eff, until)) -> (a, (eff)));
let value_spend = budget_spend | filter((_, (_, _, _, _, _, vl, _)) -> (vl, 0) ge)
                | map((a, (eff, v, at, rc, rw, vl, vw)) -> (a, (eff, v, (at, vw) add)));
let value_live = (value_spend - (value_spend | delay((_, (eff, v, until)) -> (until)))) | map((a, (eff, v, until)) -> (a, (eff, v)));
```

**Rate.** For each candidate of a budgeted action, count the live spend of its action. The candidate is
over when the count has reached the limit. In the `reduce`, `d` is how many times a value is present,
and `vals head.0.1` reads the limit off the first value.

```ddp
let cand_budget = candidates | map(((eff, action, key), _) -> ((action), (eff)))
                | join(budgets, ((action), (eff), (rc, rw, vl, vw)) -> ((action), (eff, rc, vl)));
let rate_used = cand_budget | join(rate_live, ((action), (eff, rc, vl), (other)) -> ((action, eff), (other, rc)))
              | filter((_, (other, rc)) -> ((other, 0) ne, (rc, 0) gt) and)
              | reduce((_, vals) -> ((vals map (((o, rc), d) -> d) fold_add, vals head.0.1), 1) enlist);
let over_rate = rate_used | filter((_, (n, rc)) -> (n, rc) ge) | map(((action, eff), _) -> ((eff), ()));
```

**Value.** Sum the live spend of the candidate's action, add the candidate's own value, and compare
with the limit. `value_alone` is a candidate whose action has no live spend, by the no-match idiom: its
own value alone can pass the limit.

- `over_budget`: `effect -> ()`

```ddp
let value_used = cand_budget | filter((_, (_, _, vl)) -> (vl, 0) ge)
               | join(value_live, ((action), (eff, rc, vl), (other, v)) -> ((action, eff), (other, v, vl)))
               | reduce((_, vals) -> ((vals map (((o, v, vl), d) -> ((o, 0) ne, (v, d) mul, 0) select) fold_add, vals head.0.2), 1) enlist);
let own_value = cand_budget | filter((_, (_, _, vl)) -> (vl, 0) ge) | map(((action), (eff, rc, vl)) -> ((eff), (action, vl)))
              | join(effect_values, ((eff), (action, vl), (v)) -> ((action, eff), (v, vl)));
let value_with_own = own_value | join(value_used, ((action, eff), (v, vl), (used, l)) -> ((eff), ((v, used) add, vl)));
let value_alone = own_value - (own_value | join(value_used, (k, w, _) -> (k, w)))
                | map(((action, eff), (v, vl)) -> ((eff), (v, vl)));
let over_value = (value_with_own + value_alone) | filter((_, (total, vl)) -> (total, vl) gt) | map((e, _) -> (e, ()));
let over_budget = (over_rate + over_value) | distinct;
```

### On hold

A candidate of an action with a hold check (`hold_while`) is on hold until its check clears it. The
check is a case of the action's hold workflow, keyed by the effect (§11). It clears the effect when its
newest run is done, returned `false`, and is not rolled back.

- `cleared`: `effect -> ()`
- `on_hold`: `effect -> ()`

```ddp
let run_out = runs | map(((run), (wf, case, _, st, _, _, out)) -> ((run), (st, out)));
let hold_wfs = hold_actions | map((_, (hwf)) -> ((hwf), ()));
let hold_clear = latest_runs | map(((run), (wf, case, st, fin)) -> ((wf), (run, case)))
               | join(hold_wfs, ((wf), (run, case), ()) -> ((run), (case)))
               | join(run_out, ((run), (case), (st, out)) -> ((run), (case, st, out)))
               | filter((_, (_, st, out)) -> ((st, 1) eq, (out, @FALSE@) eq) and);
let cleared = (hold_clear - (hold_clear | join(rollback, (r, v, ()) -> (r, v)))) | map((_, (case, st, out)) -> ((case), ()));
let checked = candidates | map(((eff, action, key), _) -> ((action), (eff))) | join(hold_actions, ((action), (eff), _) -> ((eff), ()));
let on_hold = checked - (checked | join(cleared, (e, (), ()) -> (e, ())));
```

### Eligible

Now the seven conditions in order. `ripe_all` delays each candidate to its `ready_at`, which is the
settle window. Then four no-match subtractions remove the blocked, the held, the conflicted and the
claimed.

- `eligible`: `(action, key) -> effect`

```ddp
let blocked = (paused + over_budget + on_hold) | distinct;
let ripe_all = candidates | delay((_, (ready)) -> (ready)) | map(((eff, action, key), _) -> ((eff), (action, key)));
let ripe = ripe_all - (ripe_all | join(blocked, (e, v, ()) -> (e, v)));
let unheld = ripe - (ripe | join(held_effects, (e, v, ()) -> (e, v)));
let by_key = unheld | map(((eff), (action, key)) -> ((action, key), (eff)));
let admissible = by_key - (by_key | join(conflicted, (k, v, ()) -> (k, v)));
let eligible = admissible - (admissible | join(claims, (k, v, ()) -> (k, v)));
output "eligible" = eligible;
output "effect_state" = effect_state;
```

## 17. Orphans and what a case may undo

`orphans` is the effects past the gate that no existing case owns. It is the same rule as inside the
`existing` block (§11), computed once more against the final `cases`. The runtime uses it to build the
inputs of undo and revisit cases.

- `orphans`: `effect -> state`

```ddp
let owned_now = decl_effects | join(case_keys, (c, (eff), ()) -> ((eff), ())) | distinct;
output "orphans" = (past_gate - (past_gate | join(owned_now, (e, v, ()) -> (e, v)))) | map((e, (action, state, at)) -> (e, (state)));
```

`undoable` is what `ctx.undo()` may undo for a case: the confirmed effects it owns whose action declares
an undo. Compensating effects are never listed. See [Undo](../../../docs/guide/concepts/undo.md).

- `undoable`: `(workflow, case, effect) -> at`

```ddp
let confirmed_plain = effect_state | filter((_, (_, _, state, _, _, _, comp, _)) -> ((state, 3) eq, (comp, 0) eq) and)
                    | map(((e), (action, key, state, ok, ov, at, comp, auto)) -> ((action), (e, at)))
                    | join(undo_actions, ((action), (e, at), _) -> ((e), (at)));
output "undoable" = owned | filter(((_, _, kind, _), _) -> (kind, 1) eq) | map(((wf, case, _, eff), _) -> ((eff), (wf, case))) | distinct
                  | join(confirmed_plain, ((eff), (wf, case), (at)) -> ((wf, case, eff), (at)));
```

## 18. Admission

`eligible` says an effect may be sent. Two runtime workers could both read that and both send. So the
runtime asks first: it writes an admission request, and the program grants one. Of the requests for one
`(action, key)`, the first whose effect is eligible wins. "First" is the smallest request.

Nothing is reserved, rechecked or released. The decision is made in the epoch the request lands,
against that epoch's `eligible`.

An action with a budget admits one request per epoch. Two effects of one action have different keys, so
each could win its own key in the same epoch, and together pass the budget. With one per epoch, each
admission's spend counts against the next.

- `admitted`: `request -> ()`

```ddp
let asks = admit_requests | map(((req), (eff, action, key)) -> ((action, key), (req, eff)));
let fit = asks | join(eligible, (k, (req, eff), (e)) -> (k, (req, eff, e))) | filter((_, (_, eff, e)) -> (eff, e) eq);
let per_key_win = fit | map((k, (req, eff, e)) -> (k, (req))) | min | map(((action, key), (req)) -> ((action), (req)));
let budgeted = budgets | map((a, _) -> (a, ()));
let budget_win = per_key_win | join(budgeted, (a, (req), ()) -> (a, (req))) | min;
let free_win = per_key_win - (per_key_win | join(budgeted, (a, (req), ()) -> (a, (req))));
output "admitted" = (budget_win + free_win) | map((_, (req)) -> ((req), ()));
```

## 19. Sealing

### What may be sealed

Only an unfinished, settled case seals anything: `settled_open`.

**A case seal.** The latest run of the case is done, asked to finish the case, and is not rolled back.

- `case_sealable`: `(workflow, case, @CASE@) -> run`

```ddp
let settled_open = case_keys - (case_keys | join(unsettled, (c, (), ()) -> (c, ()))) - finished_cases;
let finishing = latest | filter((_, (r, st, fin, at)) -> ((st, 1) eq, (fin, 1) eq) and)
              | join(settled_open, (c, (r, st, fin, at), ()) -> ((r), (c)));
let case_sealable = finishing - (finishing | join(rollback, (r, v, ()) -> (r, v)))
                  | map(((r), ((wf, case))) -> ((wf, case, @CASE@), (r)));
```

**A step or iteration seal.** The scope ended in the latest run, and that run is done or pending. A
pending run can seal the steps it got through. The scope must also:

- come after a sealed iteration, if it is an iteration with one before it (`after_prev`),
- not be sealed yet (`unsealed`), and
- have no stale read inside it by the same run (`stale_in`). A stale read elsewhere in the run rolls
  the run back but does not stop this step from sealing.

- `step_sealable`: `(workflow, case, scope) -> run`

```ddp
let scoped_all = scopes_done | map(((run, sc), (prev)) -> ((run), (sc, prev)))
               | join(latest_runs, ((run), (sc, prev), (wf, case, st, fin)) -> ((wf, case), (run, sc, prev, st)))
               | filter((_, (_, _, _, st)) -> (st, 3) ne)
               | join(settled_open, ((wf, case), (run, sc, prev, st), ()) -> ((wf, case, sc), (run, prev)));
let after_prev = scoped_all | filter((_, (_, prev)) -> (prev, 0) ne)
               | map(((wf, case, sc), (run, prev)) -> ((wf, case, prev), (sc, run)))
               | join(sealed_scopes, ((wf, case, prev), (sc, run), ()) -> ((wf, case, sc), (run)));
let scoped = (scoped_all | filter((_, (_, prev)) -> (prev, 0) eq) | map((k, (run, prev)) -> (k, (run)))) + after_prev;
let unsealed = scoped - (scoped | join(sealed_scopes, (k, v, ()) -> (k, v)));
let stale_in = stale | flatmap(((run, key, sc), (wf, case, chain)) -> ((run, wf, case), chain) cap_list map (((run, wf, case), s) -> ((wf, case, s), (run)))) | distinct;
let step_sealable = unsealed - (unsealed | join(stale_in, (k, (run), (r2)) -> (k, (run, r2))) | filter((_, (run, r2)) -> (run, r2) eq) | map((k, (run, r2)) -> (k, (run))));
```

The output is named `sealing`.

- `sealing`: `(workflow, case, scope) -> run`

```ddp
let sealable = case_sealable + step_sealable;
output "sealing" = sealable;
```

### Granting a seal

Sealing is decided as admission is. The runtime writes a seal request, and of the requests for one seal,
the first whose run is still sealable wins.

- `sealed`: `request -> ()`

```ddp
let seal_asks = seal_requests | map(((req), (wf, case, sc, run)) -> ((wf, case, sc), (req, run)));
let seal_fit = seal_asks | join(sealable, (k, (req, run), (r)) -> (k, (req, run, r))) | filter((_, (_, run, r)) -> (run, r) eq);
output "sealed" = seal_fit | map((k, (req, run, r)) -> (k, (req))) | min | map((_, (req)) -> ((req), ()));
```

## 20. Which cases are due

A case needs a run for one of two reasons:

- it is `fresh`: it exists, its workflow is registered, and it has never run. The reason is 0.
- it `changed`: a live read of its latest run is stale. The reason is the key.

A finished case is never due, and neither is a case whose seal is about to be written. A case with
several stale reads gets one row: `min` keeps the smallest reason.

- `due`: `(workflow, case) -> reason`

```ddp
let ran = runs | map(((run), (wf, case, _, _, _, _, _)) -> ((wf, case), ())) | distinct;
let declared = case_keys | map(((wf, case), ()) -> ((wf), (case))) | join(workflows, ((wf), (case), ()) -> ((wf, case), ()));
let fresh = declared - (declared | join(ran, (c, (), ()) -> (c, ())));
let changed = stale | map(((run, key, sc), (wf, case, chain)) -> ((run), (wf, case, key)))
            | join(latest_runs, ((run), (wf, case, key), _) -> ((wf, case), (key)));
let wanted = (fresh | map((c, ()) -> (c, (0)))) + changed;
let case_sealing = case_sealable | map(((wf, case, _), _) -> ((wf, case), ()));
let due = wanted - (wanted | join(finished_cases, (c, v, ()) -> (c, v))) - (wanted | join(case_sealing, (c, v, ()) -> (c, v))) | min;
output "due" = due;
```

## 21. Open tool calls

A tool request is open when a live run awaits its result key, and it has no result or its result
expired.

A run awaits a key it reads directly. It also awaits the raced key of a race that is not resolved yet:
once the race has a value, nobody waits for the raced key any more.

- `resolved`: `key -> ()`: the keys with a current value
- `awaited`: `key -> ()`

```ddp
let resolved = current | map((k, _) -> (k, ())) | distinct;
let race_refs = races | map(((ref), (key, fire)) -> ((key), (ref)));
let open_races = race_refs - (race_refs | join(resolved, (k, v, ()) -> (k, v)));
let awaited = (live_reads | map(((run, key, sc), _) -> ((key), ()))) + (open_races | map((_, (ref)) -> ((ref), ()))) | distinct;
```

`unanswered` is the awaited tool requests with no result at all. `expired` is those whose newest result
has an expiry: `delay` makes the row appear when the expiry passes, and the tool is called again.

- `open_calls`: `fingerprint -> workflow`

```ddp
let tool_requests = requests | filter((_, (_, _, kind, _)) -> (kind, 1) eq)
                  | map(((fp), (wf, case, kind, k)) -> ((k), (fp, wf)))
                  | join(awaited, ((k), (fp, wf), ()) -> ((fp), (wf)));
let unanswered = tool_requests - (tool_requests | join(results | map((fp, _) -> (fp, ())) | distinct, (fp, v, ()) -> (fp, v)));
let expired = tool_requests | join(newest_results, (fp, (wf), (nat, k, v, exp)) -> (fp, (wf, exp)))
            | filter((_, (wf, exp)) -> (exp, 0) ne)
            | delay((_, (wf, exp)) -> (exp))
            | map((fp, (wf, exp)) -> (fp, (wf)));
output "open_calls" = (unanswered + expired) | distinct;
```

## 22. Approvals

A request to a person is shown to reviewers when all of this holds:

- a live run asks for its key, directly or through an unresolved race,
- that run is not rolled back,
- the case is settled and not finished, and
- the key has no value yet.

A reviewer is never asked on behalf of a run that may not stand.

- `approvals`: `fingerprint -> (workflow, case)`

```ddp
let person = requests | filter((_, (_, _, kind, _)) -> (kind, 2) eq)
           | map(((fp), (wf, case, kind, k)) -> ((wf, case, k), (fp)));
let asking_direct = live_reads | map(((run, key, sc), (wf, case, _, _, _, _, _)) -> ((run), (wf, case, key)));
let asking_raced = live_reads | filter((_, (_, _, _, _, _, ref, _)) -> (ref, 0) ne)
                 | map(((run, key, sc), (wf, case, _, _, _, ref, _)) -> ((key), (run, wf, case, ref)));
let asking_open = asking_raced - (asking_raced | join(resolved, (k, v, ()) -> (k, v)))
                | map((_, (run, wf, case, ref)) -> ((run), (wf, case, ref)));
let asking = asking_direct + asking_open;
let asking_ok = asking - (asking | join(rollback, (r, v, ()) -> (r, v)))
              | map((_, (wf, case, key)) -> ((wf, case, key), ())) | distinct;
let queued = person | join(asking_ok, (k, (fp), ()) -> (k, (fp)));
let queued_settled = queued | map(((wf, case, k), (fp)) -> ((wf, case), (k, fp)))
                   | join(settled_open, (c, (k, fp), ()) -> ((k), (fp, c)));
let unanswered_q = queued_settled - (queued_settled | join(current, (k, v, _) -> (k, v)));
output "approvals" = unanswered_q | map((_, (fp, (wf, case))) -> ((fp), (wf, case)));
```

## 23. Case results

A case has a result when it is sealed (status 1, with the run that was sealed), or when its latest run
failed and it is not finished (status 3, with that run).

- `case_results`: `(workflow, case) -> (status, run)`

```ddp
let failed_cases = latest | filter((_, (r, st, fin, at)) -> (st, 3) eq) | map((c, (r, st, fin, at)) -> (c, (3, r)));
output "case_results" = (finished | map((c, (run, k, v)) -> (c, (1, run))))
                      + (failed_cases - (failed_cases | join(finished_cases, (c, v, ()) -> (c, v))));
```
