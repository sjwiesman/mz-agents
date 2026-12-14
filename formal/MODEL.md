# The mz-workflows execution model

The runtime uses the [node model](#stage-0-node-experiment), [pinned reads](#stage-1-pinned-reads), [action admission](#stage-2-action-admission), [provider safeguards](#stage-3-freshness-admission-and-reclamation) and [incremental loops](#stage-4-incremental-loops). The case rules below describe the archived prototype.

This is the definition of the prototype's execution model. It folds every fix of `docs/reviews/2026-11-11-paper/proof-findings.md` into one design. Three artifacts check it:

- `formal/spec/Model.tla`: the dynamic rules, checked by TLC, safety and liveness together.
- `formal/lean/Model.lean`: the static rules, proved for every state.
- This file: the definition, the design decisions and the refinement map.

The models under `formal/tla/` and the other files under `formal/lean/` are the record of the bugs. They describe the engine as written and are unchanged. `formal/simplify/` is the record of four simplification proposals. Section 12 says what this model takes from each.

## Maintain, commit and end

The engine declares effects in two modes (issue #4). `ctx.maintain` holds an effect while the case declares it, and the engine undoes it once no case that exists declares it. `ctx.commit` sends one once per case and business key, and never takes it back. `ctx.end` ends a case. A case of a case relation is one stay of its row, and a `stop` fact ends a case that did not end. This document and both checks state these rules. Each place below that they change is marked with the rule that changes it.

| Rule | Statement |
|---|---|
| E1 Ending | A run ends its case only when its body returns `ctx.end(value)`. A done run that returns plainly, and a timed wait, is accepted and the case stays live. The rest of K7 is unchanged: the acceptance of a run that ended the case is the case seal. |
| E2 Stays and stops | A case of a case relation exists while its stay is open: from its row's arrival until the row has been gone for the workflow's `grace`. A later return is a new case, `<key>~<n>`. A `stop` fact ends a case that did not end. A case that ended exists whatever its row and any `stop` say (`stopped`). What a case that departed or was stopped maintains is orphaned and undone. What it committed stays. A commit names its obligation, not its case (DD37): a stay that returns finds what an earlier stay committed for the obligation, and by default (`once_per="row"`) commits nothing more. |
| E3 Committed | The table `commitments` records the committed effects, and nothing else makes an effect committed. Its column `obligation` records the obligation of the commit intent each row acts on, at admission and at a conversion, with the issue it is for the obligation. A commit time records none: `commit_after=` is not an obligation. The gate records an effect when it admits it for a standing run that declares it with `ctx.commit` (CA). The runtime records an effect already past the gate that the latest run of a case that stands declares with `ctx.commit` (a conversion, CV, CS), and a maintained effect whose `commit_after` or `commit_at` passed while an owning run of a live case declares it (CD), both only while no undo or update that replaces it has started. A committed effect is never orphaned (CM) and never listed by `undoable:` (CU). |
| E4 Ending keeps | A finished case owns what its sealed run declares (S3). A finished parent also keeps what its child still declares, while the sealed run declares the child: the effects of the child's latest accepted run, whether or not the child is stopped later (KP). An effect the child withdraws by a later accepted run is an orphan. It is undone, or updated under `update=` (KL). |
| E5 Keys among live cases | An effect that is `confirmed` or `failed`, committed or declared by a finished case, and owned by no live unfinished case has *ended*. An effect a departed stay committed has ended, and stays ended when the next stay declares it (ES). It claims no key (EK). Business-key conflicts are enforced among live cases only. The admission of another effect of the key records each ended effect it passes, and a recorded effect claims no key again, whatever the cases declare after (ES). |
| E6 Redo | A maintained declaration of an effect the engine compensated (the undo of an orphan, or an update) declares its next issue. A case that declared the undo keeps the issue. A commit is never redone after it was sent: a `failed` commit did not write and may be reissued with `reissue=`, and an `unknown` one only on an operator's decision (DD28). The issues of a commit are those of its obligation, so a returning row or another case of the scope that runs the same body follows the same chain (DD37). There is no flag. |
| E7 Update | An orphan of an action that declares `update=`, which a live case replaces with another version of its key, gets no undo (UP). The version is admitted while the orphan holds the key, its admission records the replaced effect, and its confirmation compensates it. The replacement is fixed at admission. The update action is called with the version's args and the result the replaced effect confirmed with, and its own result becomes the version's, so a later update or undo is built from the latest. An effect is taken back once: no update is admitted while an undo of the effect it would replace is `attempting` or `unknown` (UU), and no undo is admitted while an admitted update replaces its target (UA). |

### Where the engine differs from this model

The engine follows the rules of this section: commitments are a table written at admission, at a conversion of a run that stands and at a commit time of an owned effect; a finished parent keeps what its child's latest done run declares; ended effects are recorded with the admission that passes them; and an update's replacement is fixed at admission. The mutation configs `Mut_CA`, `Mut_CD`, `Mut_CV`, `Mut_KL`, `Mut_CS`, `Mut_ES`, `Mut_ESC`, `Mut_UU`, `Mut_UA` and `Mut_UP` keep the engine's former rules, and each is still violated.

The engine has the table `accepted`, and writes into it one kind of row: scope `''` for a timed wait (DD38). It has the table `declared`, which `effect_declarers` and the undo order read and maintenance deletes only with the case (K1). It has the undo wait for orphans: the views `decided` and `undo_waits`, and an undo of an orphan is held while an asker is not decided (K4, change 2). The Settler queue is keyed by case, so a scope seal and an acceptance of one case never overlap (K7, change 1).

The gate sends only what a worker can take. Before it reserves an effect, the runtime holds a lease on a connected worker of the effect's code version, and just before the first `attempting` row it checks that the lease's connection is still open. Otherwise it writes nothing, or releases the reservation, and the effect stays idle and admissible. The ddir engine does the same in its dataflow: an input `serving(action)` holds the actions a connected worker serves, an effect is granted only while its action is served, and the runtime releases a grant not yet attempted once its effect leaves `admissible` or its action stops being served. Each of these only withholds an `attempt` step the model allows, so every safety property holds unchanged, and liveness needs the worker of H8 (L4).

What the engine still does differently is listed in the guide's [Not yet in the engine](../docs/guide/operations/architecture.md#not-yet-in-the-engine): a clean retryable refusal retried inside one execution with its key kept (K5.1, DD19), the `admitted` reservation (DD18), the acceptance of a done run and the case and scope seals read from `runs` and `seals` instead of `accepted` (K3, K7), connections that do not ask for strict serializability (K8), a recovery pass at start (K5.7, K7), no set of fresh effects (K5.4), `Client.resolve_conflict` checking nothing (DD24), and an issue key served per effect (`released:<effect_id>`) rather than per case and effect (DD30, DD39). `docs/plans/2026-11-13-implementation-gaps.md` tracks each.

## 1. Scope and assumptions

**In scope.** One runtime process at a time. It may crash at any step and restart.

**Out of scope.** Several runtimes at once, failover, upgrades, throughput.

The model guarantees its properties under these assumptions.

| # | Assumption |
|---|---|
| H1 | Materialize is strictly serializable for the runtime's statements. A read transaction reads every key at one timestamp. Every connection sets `transaction_isolation = 'strict serializable'` and the runtime refuses to start otherwise. |
| H2 | At most one runtime process runs against an engine schema. A restarted runtime starts after the one before it has stopped. |
| H3 | A body is a function of its snapshot, `ctx.now` and the code version. It does no I/O outside `ctx`. |
| H4 | A tool may be called more than once. |
| H5 | An action body classifies the outcome of a request honestly: `ok` means the write happened, `retryable` and `permanent` mean that this request did not write, `unknown` means either. A type the author lists in `retryable=` or `permanent=` of the action is the author's promise that an exception of that type means no request was sent, or that the request did not write: it is answered as that refusal. An exception the body does not classify and the author does not list is `unknown` (DD27, DD31). A lost response, where no answer reaches the runtime, also means either. A refusal says nothing about an earlier request for the same effect: a target, or a gateway in front of it, may refuse a request for an effect it already wrote. The target of an action with a window deduplicates by idempotency key, and replays the first result, for at least `ttl` plus one request timeout. |
| H6 | Rows of one table that a view orders by `at` carry stamps in commit order. This holds because one runtime writes them and a write commits after every time already read. |
| H7 | No undo case, check case or descendant of one declares an effect that can be an orphan, and child nesting is acyclic. `cases` fails with an error at a recursion limit otherwise. |
| H8 | For liveness only: every runtime loop that has work takes its next step, a dead runtime restarts, a worker of every deployed code version is eventually connected with free capacity and answers, and inputs change finitely often. |
| H9 | An `unknown` effect is reissued only on an operator's decision to reissue it. An effect has at most one decision, written while the effect is `unknown`, and the decision is never taken back. The SDK enforces the first: the one path to that reissue is `ctx.maintain` or `ctx.commit` applying the decision it read, and `reissue=` refuses the errors of an `unknown` effect. `Client.decide` enforces the second (DD28). |

## 2. State

All durable state is rows of insert-only tables, except where maintenance deletes. Every row carries a stamp `at` from the logical clock.

| Name | Content |
|---|---|
| **Keys** | Every value a body can read is the current value of a key: an input row, a result, an outcome, a seal, a timer, an operator's decision, what the case has in flight and may undo, the issue of an effect the case declares. `current(k)` is a view. An absent key has the value `NULL`. A timer key (`after:`) is absent until the logical clock reaches the deadline of the latest run's read of it. |
| **Cases** | A case is (workflow, case ID). A root case comes from a case relation or a `start` fact. A child case comes from a declaration of a parent. |
| **Runs** | `runs[c]` is the sequence of recorded runs of case `c`, in version order. A run has a status (`done`, `pending`, `failed`), a flag `ends` (its body returned `ctx.end`), its output, its reads with the values seen, and its declarations: effects, children, scopes that ended with their outputs, requests. A pending run records the keys it waits on (`suspended_on`), and a timer read records its deadline (`fire_at`). A *timed wait* is a pending run whose `suspended_on` holds only timer keys, each read with a deadline later than the run's `read_at`. Its *deadline* is the least of those. |
| **Reads** | One row per key read, with the value at `read_at` and the scope it was made in. A read is a *premise* of its run unless the run peeked it. A peek is recorded with the value seen and the scope it was made in, and is read by no rule (DD39). When the latest run was pending and no premise of a scope moved since, the next run peeks a key in that scope with the value the latest run saw there (DD41). |
| **Accepted** | `accepted`: rows (run, scope). Scope `''` accepts the body of the run. Scope `S` accepts the run's execution of scope `S`, and is the seal of `S`. No row carries an output: an output is read from the run the row names. |
| **Declared** | `declared`: rows (case, kind, ref), one for every effect and every child a recorded run of the case declared. `kind` is `effect` or `child`. A row is written when the run is recorded and deleted only when the case is archived. |
| **Outbox** | Rows `attempting`, `retryable`, `confirmed`, `failed`, `unknown`. `attempts[e]` counts the `attempting` rows of `e` over its whole life. `e` is *dirty* when one of its `attempting` rows is followed by another `attempting` row. The window of `e` opens at its first `attempting` row after its newest `retryable` row. An undo is an effect and has the same rows, with the effect it compensates. |
| **Commitments** | `commitments`: the committed effects (E3). Insert only. |
| **Stops** | `stopped`: the cases whose row departed after its grace, or that a `stop` fact names. |
| **Replacements** | The effect an admitted update replaces, recorded with its admission (E7). |
| **Ended** | `ended`: the effects that had ended when another effect of their key was admitted, recorded with that admission (E5). Insert only. |
| **Resolutions** | `resolution[key]` is the effect an operator chose for a contested key. |
| **Decisions** | `decision[e]` is what an operator decided for the `unknown` effect `e`: `reissue`, `done` or `abandon`, with a result for `done`. At most one per effect. `ctx.maintain` or `ctx.commit` and `ctx.undo()` read it as the key `decision:<e>`, and no rule of the engine reads it. |
| **Requests** | A tool call (a model is asked from a tool body) or an approval is a read of a `result:` key plus a ledger row. An answer is a write to that key. |
| **Time** | The logical clock of Materialize. No rule compares it with a process clock. |
| **Runtime memory** | The snapshot of an invocation in flight. The verdict of a Settler recheck. For each effect, whether this process wrote its newest `attempting` row and has not yet sent the request: the effect is then *fresh*. A crash erases all three. |

The stored tables the rules read are six: `runs`, `intents`, `accepted`, `declared`, `outbox` and `conflict_resolutions`. E1 to E7 add `commitments`, `stays` and the `stop` facts. The replacement and the ended effects an admission records are columns of its outbox row. The table `decisions` is read by the SDK only, through `current`.

## 3. Derived relations

Each is a function of the state at one timestamp. `formal/lean/Model.lean` defines them over the record files, and `formal/spec/Model.tla` as operators.

| Relation | Definition |
|---|---|
| `base(c)` | The newest run of `c` with a row of `accepted` for scope `''`. |
| `finished(c)` | `base(c)` returned `ctx.end` (E1). That run is the *sealed run* of `c`, its acceptance is the *case seal*, and its output is the result of the case. |
| `latest(c)` | For a finished case: its sealed run. Otherwise the newest run maintenance has not deleted. |
| `owning(c)` | The runs from `base(c)` to `latest(c)`, both included. Every run when the case has no base. |
| `sealed(c, S)` | The run with a row of `accepted` for scope `S`, with the output that run recorded for `S`. |
| `live_reads(c)` | The premises of `latest(c)` of an unfinished case, except those made in a sealed scope. Peeks are left out. One exception to the exception: the read of a scope's own `sealed:` key, recorded absent, by a run the seal does not name, stays live. |
| `rolled_back(c)` | Some live read of `c` differs from `current`. |
| `cases` | A root that is not stopped, a finished case, or a child that an owning run of a case in `cases` declares and that is not stopped. A finished case is in `cases` whatever its parent declares and whether or not it is stopped (E2). Derived undo cases are roots. |
| `owned(c)` | For `c` in `cases`: the effects and children the runs of `owning(c)` declare, in the body or in a sealed scope the run reaches. |
| `settled(c)` | A root, a finished case, or a child that `latest(p)` declares for a parent `p` that stands. |
| `stands(c)` | `c` is settled, and `latest(c)` is neither failed nor rolled back. |
| `decided(c)` | `c` stands, and `latest(c)` is `base(c)`. |
| `valid(e)` | `latest(c)` names `e` for some `c` that stands. |
| `wants(c, k)` | The effects of key `k` that `latest(c)` names. When it names none: the effects of key `k` in `owned(c)`. |
| `state(e)` | `compensated` when the outbox has the undo of `e` `confirmed`. Otherwise `idle` when `e` has no row or its newest row is `retryable`. Otherwise its newest row: `attempting`, `confirmed`, `failed` or `unknown`. |
| `contended(e)` | Some case in `cases` wants another effect of `e`'s key whose state is `idle`. |
| `conflict(e)` | The key has a resolution that is not `e`, or it has none and `e` is contended. |
| `yields(f, e)` | `state(f)` is `failed` or `unknown`, `e` is declared as the reissue of `f`, and `valid(e)`. Or `state(f)` is `failed` and `resolution[key]` is `e`. |
| `blocks(f, e)` | `f` is another effect of the key of `e`, `state(f)` is not `idle` or `compensated`, and not `yields(f, e)`. |
| `admissible(e)` | `state(e)` is `idle`, `valid(e)`, not `conflict(e)`, no effect blocks `e`, and no pause, check, budget or settle window blocks it. For an undo, "`undo_admissible` or `asked_undo` of its target, and not `update_admitted` of its target" stands in for `valid` and `conflict`. |
| `committed(e)` | `commitments` has `e` (E3). |
| `kept_by_parent(e)` | A finished parent's sealed run declares a child, and `base` of that child declares `e` (E4). |
| `ended_now(e)` | `state(e)` is `confirmed` or `failed`, `e` is committed or a sealed run declares it, and no live unfinished case owns it (E5). |
| `ended(e)` | `ended_now(e)`, or the table `ended` has `e`. |
| `updates(f, e)` | The action of `f` declares `update=`, `f` is `confirmed`, not committed, owned by no case and not kept by a finished parent, no undo of `f` is `attempting` or `unknown`, and the latest run of a live case declares `e`, another version of its key. |
| `update_admitted(f)` | The admission of an effect recorded `f` as the effect it replaces, and that effect is `attempting` or `unknown`. |
| `orphaned(e)` | `state(e)` is `attempting` or `confirmed`, `e` compensates nothing, no case in `cases` owns it, it is not committed, and no finished parent keeps it. |
| `related(a, b)` | `declared` has effect rows of one case for both. |
| `undo_case(e)` | `e` is an orphan, confirmed, with a declared undo, no live case declares another version of its key under an `update=` action, and no related orphan with an undo is in flight or was confirmed later. |
| `askers(e)` | The cases with an effect row in `declared` for `e`, and every case with a child row for an asker. |
| `undo_admissible(e)` | `undo_case(e)`, and every asker of `e` that is in `cases` is decided. |
| `undoable(c)` | The effects in `owned(c)` that are `confirmed`, not committed, and whose action declares an undo, newest confirmed first. |
| `open(c)` | The effects in `owned(c)` that compensate nothing and whose state is `idle`, `attempting`, or `unknown` with no decision, each with its state. The key `undoable:<c>` has the two values `open(c)` and `undoable(c)`. |
| `in_flight(c, r)` | For a run `r` of `c`: the effects of `open(c)` that are `attempting` or `unknown`, and the `idle` effects that `r` names. |
| `released(c, e)` | `state(e)` is `compensated`, and `declared` has no effect row of `c` for the undo of `e`: the engine compensated it, by an undo case or an update (E6). |
| `issue(c, e)` | The first issue at or after `e`, along `reissue_of`, that is not released to `c`. It is the value of the key `issue:<c>/<e>`. |
| `asks(c, e)` | `c` stands, and `latest(c)` names the undo of `e`. |
| `waited(e)` | The cases with an effect row in `declared` for `e` that do not ask for its undo, and every case with a child row for a case in `waited(e)` that does not ask either. |
| `asked_undo(e)` | `state(e)` is `confirmed`, some case asks for the undo of `e`, every case in `cases` that owns `e` asks for it, and every case of `waited(e)` that is in `cases` is decided. |
| `due(c)` | `c` is in `cases`, unfinished, and has no run or is rolled back. |
| `acceptable(c, '')` | `c` stands, is not decided and not finished, and `latest(c)` is done or a timed wait. |
| `acceptable(c, S)` | `c` is settled and unfinished, `S` is not sealed, `latest(c)` ended `S`, and every premise made in `S` or under it is current. |
| `outcome(c)` | For a finished case, the output of its sealed run. Otherwise the output of the newest done run of `c`, which may be older than `base(c)`. |
| `stale(r)` | `r` is a kept run of its case that is not an owning run, no scope acceptance names it, and `r` is not the newest done run of its case. |

The levels of certainty nest, each a conjunct on the one before: a decided case stands, a case that stands is settled, a settled case is in `cases`.

A declaration is *held* when it is owned and its case does not want it through a latest run that stands.

An effect is *uncertain* when its state is `attempting` and it is not fresh. A refusal is *clean* when the effect is not dirty.

## 4. Rules

The eight rules of the paper, restated. Each names the fixes it folds in.

**K1 Record.** An invocation opens one read transaction, takes `read_at`, and reads every key the body needs at `read_at`, except a peek it holds from the latest run, whose value is that run's (DD41). It records the run in a later write transaction: the run, its reads with the values seen, its peeks with the values seen, its declarations, and one row of `declared` per effect or child declared (C2). The write reads nothing, accepts nothing and is never refused. A run recorded after one of its values changed is recorded rolled back. A run recorded after its case finished is recorded and never read (A1).

**K2 Validate.** A run is valid while every live read of its case matches `current`. A peek is no live read: a change to a peeked key makes no run invalid and no case due (DD39). Validation never stops for an unfinished case. The engine re-runs a case in `due`. A run that executed a scope afresh is rolled back once another run's execution of that scope is sealed (B1), and its re-run reads the seal. This holds even when the two executions agree on the output, which costs one re-run.

**K3 Own.** A case owns what the runs of `owning(c)` declare: the runs from its base to its latest run. An acceptance moves the base to the accepted run, a done run or a timed wait, and that withdraws what the run omits. Any other run holds what an earlier owning run declared: a pending run that is not a timed wait, a failed run, and a done run or timed wait that no recheck has accepted (A2). A finished case owns exactly what its sealed run declared, whatever was recorded after the seal (A1). A parent that drops a finished child withdraws nothing of it: the child exists, is settled and keeps the effects of its sealed run.

**K4 Hold.** No binding write is made for a case that does not stand. A binding write is an `attempting` row written for an idle effect or an idle undo, a request shown to a person, or an acceptance. Each binding write is taken at a read of `stands`, in a transaction strictly after the run was recorded. An undo also waits until every case that asked for its target, itself or through a child, and still exists, is decided (C1). The wait holds while such a case is not decided, also when it is pending on an approval that has nothing to do with the target. A case accepted on a timed wait is decided until its timer fires or a premise changes. One kind of case is left out of the wait: a case that asks for the undo by the latest run it stands on (K6, DD26). An effect declared in a sealed scope is admitted under the same rule as one declared in the body (A3).

**K5 Gate.** An effect is admitted once under its key. The handler of a key has two steps. An effect has five stored states, and `compensated` is read from its undo.

```
               admissible                    ok                 its undo is confirmed
  idle ----------------------> attempting --------> confirmed - - - - - - - - - - - -> compensated
    ^                           |  ^   |
    |   retryable refusal,      |  |   |   uncertain and window open:
    +-- clean, attempt left ----+  +---+   sent again
                                |
                                +------> failed     any other refusal, clean
                                +------> unknown    any other refusal, dirty
                                +------> unknown    uncertain and window closed
```

1. *Attempt.* Every request follows an `attempting` row of its own. The handler writes the row in two cases and in no other.
   - The effect is `idle`, so it is known not to have written. The handler reads `admissible(e)` and writes the row if it holds. With the row it records what the same read gave: the commitment of an effect a standing run commits (E3), the effect it replaces by an update (E7), and the ended effects of its key (E5). If it does not hold the handler writes nothing: an idle effect holds no key. The first request for an effect, a retry after a refusal, and a request after the effect was dropped and declared again are this one case (F2).
   - The effect is uncertain. A request for it may have written. The handler writes the row if the window of the effect is open, whatever `admissible` says (F3). If the window is closed it writes `unknown` (W).
2. *Send.* The request is sent after its `attempting` row. A lost response writes nothing and leaves the effect uncertain. Any other answer writes by one table, read with two facts of the outbox. *Clean*: the effect is not dirty, so every earlier request was answered by a refusal. *Left*: `attempts[e]` is below `max_attempts`.

   | Answer | Clean | Dirty |
   |---|---|---|
   | `ok` | `confirmed` | `confirmed` |
   | `retryable`, attempt left | a `retryable` row: the effect is `idle` (F6) | no row: the effect stays uncertain |
   | `retryable`, no attempt left | `failed` | `unknown` |
   | `permanent` | `failed` | `unknown` |
   | `unknown`, attempt left | no row: the effect is uncertain | no row: the effect stays uncertain |
   | `unknown`, no attempt left | `unknown` | `unknown` |

   A dirty refusal never writes `failed` and never makes the effect idle, because the refusal says nothing about the earlier request (U, H5). An `unknown` answer is not a refusal: it never writes `failed` or `retryable`, and the next request for the effect, if one is sent, is the uncertain case of step 1 (DD27). The table has no row for an exception type: an exception of a type listed in `retryable=` enters as the answer `retryable`, one listed in `permanent=` as `permanent`, and any other as `unknown` (DD31).
3. *Count and window.* `max_attempts` is the number of `attempting` rows after which a `retryable` refusal ends the effect. It counts over the whole life of the effect ID and never restarts. It is read only when a `retryable` refusal or an `unknown` answer arrives, never before a request. The window bounds how long an uncertain effect is sent again. It is read only in the uncertain case of step 1, against `ttl` minus the request timeout (F7). It opens at the first `attempting` row after the newest `retryable` row: every request before that row was refused cleanly, so the target saw no write before it. The idempotency class of an action is the length of its window, and `NotIdempotent` is a window of 0.
4. *Lock.* An effect holds its key while its state is `attempting`, `confirmed`, `failed` or `unknown`. A `retryable` row gives the key back, and so does the `confirmed` row of its undo. A `failed` or an `unknown` effect yields the key to its reissue while a valid run declares that reissue (F1, F8, F10). A `failed` effect also yields it to the version an operator's resolution of the key names (DD24). It yields to no other effect, whatever a case wants (FK). An effect that has ended holds no key (E5), and one that an admission recorded as ended holds none from then on. An orphan that `updates(f, e)` names, or that an admitted update replaces, holds none against the version that replaces it (E7). An `unknown` effect yields to its reissue alone, whatever an operator resolved. The reissue of an `unknown` effect is an operator's choice (H9), and the two effects may both have written. Only an `idle` effect is admissible, so a `failed` or an `unknown` effect is never sent again, whether or not it yielded its key (F9).
5. *One handler.* One handler works on a key at a time, and each step reads the outbox state it acts on while it holds the key's in-process lock (F4, F5). The read of `admissible` and the `attempting` row that follows are one step of that handler. No reservation row exists.

**K6 Compensate.** An admitted effect that no case owns is an orphan. An orphan with a declared undo gets an undo case while `undo_case` holds. The undo is an effect on a key of its own, and K5 applies to it without change. Its `admissible` reads `undo_admissible` of its target. So an idle undo, before its first request or after a refusal, is not sent while a case owns its target again, while an asker is not decided, or out of the undo order, and is sent once `undo_admissible` holds again. The `confirmed` row of the undo is what compensates its target: no second row is written. An undo that ends `failed` or `unknown` leaves its target confirmed with its key, and nothing starts it again. Orphans one case declared are undone newest confirmed first, and the order reads `declared`, which maintenance does not delete (C2).

A case may also ask for the undo of an effect it owns. `ctx.undo()` first reads what its case has in flight and ends the run pending while `in_flight(c, r)` is not empty (DD29). Then it declares, for the newest effect of `undoable(c)`, the undo with `compensates=` and awaits its outcome. The undo is the same effect as the one an undo case would declare, with the same ID, the same key and the same outbox rows. Its `admissible` reads `asked_undo` of its target as a second arm beside `undo_admissible`. The arm holds when every case that owns the target asks for the undo by the latest run it stands on, and every other asker that still exists is decided. The order is in the reads of `ctx.undo()`: a run that asks stands only while nothing of its case is in flight and its target is the newest entry of `undoable:`. A case that asks is not waited for, and neither is a parent that is an asker only through children that ask: the child stands, so the parent's latest run declares it. One undo effect serves both arms, so a target is undone at most once whichever arm admitted the request (DD26).

A maintained declaration of an effect is a read of the key `issue:<c>/<e>`, and the run declares the issue the key gives. The key moves past an issue that is released to the case: compensated, by an undo the case did not declare or by an update. So a run that declares an effect the engine undid declares its next issue, with `reissue_of` set to the compensated one, and an await of the effect awaits that issue. A case that declared the undo itself keeps the compensated issue, and its await raises `EffectUndoneError` (DD30). A commit reads no issue: its ID names its case, and it is never redone (E6).

An orphan of an action that declares `update=`, which a live case replaces with another version of its key, gets no undo case. The version is admitted while the orphan holds its key, its admission records the orphan it replaces, and its `confirmed` row compensates the orphan in the same transaction. The update action runs in place of the action (E7), given the version's args and the orphan's recorded result. The orphan is fixed at admission, so every attempt of the update is given the same result. Its own result is recorded with its `confirmed` row, and the undo or update of the version reads that one. An undo and an update of one effect exclude each other. An effect is not updated while an undo of it is `attempting` or `unknown`: the version waits for the key, and takes it as an action once the undo confirmed. An undo that is idle or `failed` wrote nothing and keeps no update away. No undo, by an undo case or asked for, is admitted while an admitted update of its target is `attempting` or `unknown`.

**K9 Commit.** A committed effect is a row of `commitments`, written in three places and in no other (E3). The gate writes it with the `attempting` row of an idle effect that a standing run declares with `ctx.commit`. The runtime writes it for an effect past the gate that the latest run of a case that stands declares with `ctx.commit`, and for a maintained effect whose commit time passed while an owning run of a live case, done or pending, declares it. The last two are written only while no undo of the effect, and no update that replaces it, has an `attempting` row. A commitment is a binding write in the sense of K4: none is recorded on a held declaration. A committed effect is never orphaned and `undoable:` leaves it out, so no undo is sent for it.

**K7 Settle.** One Settler handler per case (B2) has one job, for a scope: recheck `acceptable(c, scope)` for the latest run, then write one row of `accepted` with that run and the scope.

- The recheck is in a transaction strictly after the one that recorded the run. The verdict is held in memory and dies with the process. The write reads nothing. No `reserved` row exists.
- The acceptance of the body of a run that asked to end its case is the case seal. It is final: from that row on the case is finished, its latest run is that run, and no later run of the case is read.
- The acceptance of a scope is the seal of the scope. The seal's output is the output its run recorded for the scope.

**K8 Time.** Every stamp a view compares comes from the logical clock, and stamp order is commit order for the rows of one case, one scope and one effect (assumption H6). The one comparison of a run's own stamps is that of DD38: a response's `fire_at` against its own `read_at`, both from the logical clock.

**Maintenance.** Maintenance deletes stale runs with their reads and declarations. It keeps the owning runs of every case, every run a scope acceptance names (M2), and the newest done run of every case, which its outcome reads (M3). It deletes no row of `declared`, `accepted` or the outbox of an unarchived case.

**Recovery.** A restart runs the loops. Nothing else is needed: an invocation in flight recorded nothing, a Settler verdict in memory wrote nothing, and the two outbox states that are not final name their step. An `idle` effect is attempted when it is admissible. An `attempting` effect is uncertain after a restart and takes the uncertain case of K5.1. The sweep is the same handler.

## 5. Properties

S is safety, L is liveness. "Current" means current in the run's premises: S7, O1 and L2 say nothing of a peeked value (DD39). "TLC" names the property in `Model.tla`. "Lean" names the theorem in `Model.lean` or the record file it restates.

### Seals

| # | Kind | Property | Checked |
|---|---|---|---|
| S1 | S | **SealFinal.** A seal, once written, never changes: a finished case stays finished with the same sealed run, a sealed scope keeps its run, and the run a seal names is kept with its output. | TLC `SealFinal`. Lean `seal_is_final`, `record_sealed` |
| S2 | S | **CaseSealOwns.** The owning run of a finished case is its sealed run and no other. | TLC. Lean `sealed_owning`, `sealed_accepted` |
| S3 | S | **SealedEffectsKept.** No effect of a sealed run is an orphan, whatever the parent of the finished case declares and whether or not the case was stopped. | TLC. Lean `sealed_effect_not_orphan`, `late_record_invisible`, `finished_exists` |
| S4 | S | **SealedRunIsLive.** A finished case exists and stands, and the effects that may be admitted for it are exactly those of its sealed run. | TLC. Lean `finished_decided` |
| S5 | S | **NoLateOwner.** A run recorded after a seal it does not agree with never stands. | TLC |
| S6 | S | **StepSealRespected.** The run that stands for a case computed with the sealed output of each of its sealed steps. | TLC |
| S7 | S | **SealedWasValid.** A case seal names a run that was, at some instant after its record, the latest run, done, current, and of a settled case. | TLC |

### Ownership and hold

| # | Kind | Property | Checked |
|---|---|---|---|
| O1 | S | **AcceptedWasValid.** An accepted run was, at some instant after its record, the latest run, done or a timed wait, current, and of a settled case. | TLC |
| O2 | S | **WithdrawalDecided.** If an effect is an orphan and a case that exists declared it, a run of that case that was valid omits it, and so does every later run. | TLC. Lean `orphan_only_if_decided`, `unaccepted_orphans_nothing` |
| O3 | S | **ChildDropDecided.** A child that was declared and no longer exists, while no case is stopped, was dropped by a run of its parent that was valid, and by every later run. | TLC. Lean `stopped_not_base` |
| O4 | S | **NoHeldAdmission.** An `attempting` row is written for an idle effect only if the newest run of a settled case names it, is current and did not fail. | TLC. Lean `wanted_has_standing_owner`, `held_never_wanted` |
| O5 | S | **NoUndoWhileUndecided.** An `attempting` row is written for an idle undo only if every case that asked for its target, itself or through a child, and still exists is decided. A case does not count when its newest run names the undo, is current and did not fail, and the case is settled. A parent does not count when it is an asker only through such cases. | TLC. Lean `no_undo_while_asker_undecided`, `no_undo_for_unsettled_declarer`, `no_undo_while_parent_redecides`, `undo_retry_waits`, `no_asked_undo_while_other_asker_undecided`, `asker_not_waited`, `waited_is_asker` |
| O6 | S | **NoUnaskedUndo.** An `attempting` row is written for an idle undo while a case that exists owns its target only if the newest run of every such case names the undo, is current and did not fail, and the case is settled. So an undo is not sent for an effect another case still owns, and not on the word of a run that was rolled back before the row. | TLC. Lean `no_asked_undo_while_other_owns`, `asked_undo_needs_standing_asker`, `rolled_back_does_not_ask`, `undo_of_owned_needs_every_owner`, `orphan_has_no_owner` |
| O7 | S | **WaitRecheckedBeforeDeadline.** A pending run is accepted only if it waits on timers alone and, at the instant of its recheck, it was the latest run, current, of a settled case, and the clock was before its deadline. It is stated at the recheck, not at the write: the write reads nothing, and the clock may pass the deadline between the two, which is the residue of section 11. | TLC. Lean `acceptable_iff`, `mixed_wait_not_acceptable`, `past_due_wait_rolled_back` |
| O8 | S | **WaitWithdrawalHolds.** Let `r` be an accepted pending run of `c`, `W` the keys it was suspended on, `d` its deadline, and `E` the effects that left `owned(c)` at its acceptance. Before the clock reaches `d`, no `attempting` row is written for an idle effect of `E`, or for the next issue of one, on the word of a run of `c` whose snapshot equals that of `r` on every key outside `W`: premises, peeked rows and other timer reads alike. So what the wait withdrew is not sent again before the deadline while nothing but what the run waited on changed. It does not cover a run whose snapshot differs elsewhere, nor a body that branches on `ctx.now`, which the spec's bodies do not read. | TLC. Lean `wait_declares_as_fired` |
| X1 | S | **LevelsNest.** A decided case stands, a case that stands is settled, a settled case exists. | TLC. Lean `levels_nest`, `decided_iff` |
| X2 | S | **BaseAdvances.** The base of a case only moves to a newer run. | TLC |

An `attempting` row for an idle effect is the first request or a retry after a clean refusal. These are the two events the phrase "passes its recheck or a retry recheck" names in the record models.

### Gate

Every gate property is stated for effects and undos alike. An `unknown` effect is *replaced* once its reissue is not idle.

| # | Kind | Property | Checked |
|---|---|---|---|
| G1 | S | **AppliedIsRecorded.** A write happened at a target only for an effect that is not idle and has an `attempting` row. | TLC |
| G2 | S | **NonIdemAppliedOnce.** The write of an effect with a window of 0 happens at most once. | TLC |
| G3 | S | **IdemAppliedOnce.** The write of an effect with a window happens at most once, under H5. | TLC |
| G4 | S | **KeyExclusive, RetryKeepsKey.** At most one effect of a key is `attempting`, `confirmed` or `unknown`, not counting a replaced effect, an effect that has ended (E5) or an orphan an update replaces (E7). No effect gets an `attempting` row while another effect of its key is idle between two attempts, valid and unconflicted. | TLC. Lean `admissible_key_free`, `key_not_taken_from_wanted`, `ended_frees_key`, `updating_frees_key`, `claims_blocks`, `marked_frees_key`, `admission_marks_ended`, `marks_grow`, `ended_never_reclaims` |
| G5 | S | **OneWritePerKey.** Of the effects of one key, at most one is written and not compensated, not counting a replaced effect, an effect that has ended or an orphan an update replaces. | TLC |
| G6 | S | **OutcomeTruth.** A `confirmed` or `compensated` effect was written. A `failed` effect was not. This holds against a target that may refuse a request for an effect it already wrote, and against an action body that answers `unknown` after a write. | TLC. Lean `dirty_never_failed_nor_idle`, `unknown_answer_keeps_doubt`, `failed_needs_clean_refusal` |
| G7 | S | **FinalIsStable.** A `confirmed`, `failed` or `unknown` row never changes, and a compensated effect stays compensated. | TLC. Lean `attempt_keeps_final`, `final_never_admissible` |
| G8 | S | **UnknownIsHonest.** An effect is `unknown` only after an attempt whose outcome the runtime did not see as clean: a lost response, a crash, or an `unknown` answer. | TLC. Lean `unknown_needs_dirty`, `refusal_unknown_needs_dirty`, `unlisted_is_unknown`, `refusal_is_promised` |
| G9 | S | **IdemFinalWasSent.** An effect with a window is final only after a request for it was sent, or its window closed. | TLC. Lean `uncertain_needs_window` |
| G10 | S | **NoStaleRetry, NoStaleResume.** No request is sent for an effect that the runtime knows did not run and that is not admissible. For an undo: no retry is sent after its target is owned again or an asker stopped being decided. | TLC. Lean `attempt_needs_admissible`, `stale_attempt_stays_idle`, `undo_retry_waits` |
| G11 | S | **NoContestedCommit.** An `attempting` row is written for an idle effect only if no case that exists wants another version of its key that is idle, or an operator chose it. | TLC. Lean `uncontested_safe`, `wants_latest` |
| G12 | S | **GivenUpIsDead.** A `failed` or an `unknown` effect is never admissible or sent again, whether or not it yielded its key to a reissue. | TLC. Lean `final_never_admissible`, `attempt_keeps_final` |
| G13 | S | **UnknownReissueIsChosen.** A request starts for an effect while another effect of its key is `unknown` only if it is the reissue of that effect and an operator's decision for the `unknown` effect is `reissue`. No request starts on the decision `done` or `abandon`, without a decision, or on a conflict resolution. | TLC. Lean `not_reissue_blocked`, `gave_up_keeps_key`, `unknown_keeps_key`, `reissue_needs_decision`, `undecided_waits`, `raise_reads_no_decision`, `reissue_arg_not_unknown` |
| G14 | S | **RetryableIsRetried.** A clean `retryable` refusal with an attempt left never ends an effect or an undo `failed`. | TLC. Lean `retryable_is_retried`, `listed_retryable_counts` |
| G15 | S | **FailedKeepsKey.** A request starts for an effect while another effect of its key is `failed` only if it is the reissue of that effect, or the version an operator's resolution of the key names. | TLC. Lean `failed_keeps_key`, `failed_yields_to_chosen` |
| G17 | S | **OnceObligation.** For every commit obligation, at most one effect recorded for it is `attempting`, `confirmed` or `unknown`, not counting an `unknown` effect whose reissue an operator chose, which may have written beside its reissue as for a key (H9, DD13). A `failed` effect did not write and is not counted. It quantifies over obligations, not effect IDs, so it sees a second effect with a fresh ID (DD37). | TLC `OnceObligation`, exercised by `Return`, `ReturnConvert`, `ShareKey`, `DecideReturn`, `CommitReissue`. Lean `commit_admissible_obligation_free`, `failed_holds_no_obligation` |
| G16 | S | **UnknownIsCounted.** An `unknown` answer with no attempt left ends the effect `unknown`. The effect is not sent again. | TLC. Lean `unknown_answer_is_counted` |

### Compensation and maintenance

| # | Kind | Property | Checked |
|---|---|---|---|
| U1 | S | **UndoNewestFirst.** An `attempting` row is written for an idle undo of a target no case owns only if no orphan that one case declared with its target is in flight or was confirmed later. For a target a case owns: only if no effect with an undo that a case asking for the undo owns is in flight or was confirmed later. | TLC. Lean `undo_newest_first`, `undo_one_at_a_time`, `undo_retry_newest_first`, `asked_undo_newest_first`, `undo_waits_for_flight` |
| U2 | S | **UndoOnlyConfirmed.** Only a confirmed effect is undone or updated. Its target is compensated exactly when the undo, or the update that replaced it, is confirmed, and that write happens at most once (G2, G3). | TLC. Lean `compensated_iff`, `no_undo_not_compensated` |
| U3 | S | **SagaLeavesNothing.** A case that an accepted run ended or decided by returning from `ctx.undo()` owns no effect that is `idle` or `attempting`, no `unknown` effect without an operator's decision, and no `confirmed` effect with a declared undo that is not committed. So no maintained effect of a saga confirms after the saga ended and stays in place. | TLC. Lean `undo_returns_clean`, `held_idle_not_in_flight` |
| U4 | S | **IssueAfterUndo.** A run declares the next issue in place of an effect only if it read that effect `compensated`, so it was recorded after the undo confirmed, only if its case has no row in `declared` for that undo, and only if the run maintains the effect. A `failed` or an `unknown` effect gets no next issue this way, and neither does a commit. Or it read the effect `unknown` and the operator's decision `reissue`, in either mode (DD28). The first `attempting` row of the next issue is under O4 like any other. | TLC `IssueAfterUndo`. Lean `issue_after_undo`, `own_undo_keeps_issue`, `engine_undo_released`, `commit_not_redone`, `failed_commit_reissue`, `commit_reissue_arg_failed_only`, `gave_up_no_issue`, `issue_is_first_unreleased`, `undone_kept_iff`, `released_frees_key`, `undone_reissue_possible` |
| U5 | S | **TakenBackOnce.** No effect is both undone and updated: an effect an admitted update replaces gets no undo, and one whose undo is in flight or `unknown` is not updated. | TLC. Lean `update_waits_for_undo`, `undo_waits_for_update`, `settled_undo_allows_update` |
| U6 | S | **ReplacedNotUndone.** No `attempting` row is written for an idle undo of an orphan of an `update=` action while a live case owns another version of its key. The orphan is updated in place. | TLC |
| C1 | S | **CommittedKept.** A committed effect, and an effect admitted for a standing run that commits it, is never compensated. No `attempting` row is written for an undo while its target is committed. | TLC. Lean `committed_not_orphan`, `undoable_not_committed`, `no_undo_of_committed` |
| C3 | S | **NoHeldCommit.** A conversion is recorded only while the newest run of a settled case declares the effect with `ctx.commit`, is current and did not fail. | TLC. Lean `rolled_back_does_not_convert` |
| C2 | S | **ChildOfEndedKept.** No `attempting` row is written for an undo of an effect the latest accepted run of a child declares, once a finished parent's sealed run declares that child, unless the child asks for the undo. A stop of the child changes nothing of this. | TLC. Lean `kept_by_parent_not_orphan`, `kept_iff`, `withdrawn_not_kept`, `unaccepted_not_kept` |
| M1 | S | **MaintenanceInvisible.** Deleting a stale run changes no derived relation, `kept_by_parent`, `outcome` and what the runtime may record in `commitments` included. | TLC. Lean `maintenance_invisible`, `late_maintenance_invisible`, `Undo.maintenance_keeps_cases` |
| M3 | S | **OutcomeKept.** Maintenance never deletes the newest done run of an unfinished case that exists. | TLC `OutcomeKept`. Lean `maintenance_invisible`, `outcome_survives_wait` |
| R1 | S | **Convergence of `cases`.** Under H7 the recursion has one fixpoint, reached in a number of rounds bounded by the nesting depth. | Lean `cases_converges` |

Recovery has no property of its own: every property above is checked with crashes at every step.

### Liveness

All under H8. TLC checks each as "eventually always", after the bounded environment has gone quiet.

| # | Kind | Property | Checked |
|---|---|---|---|
| L1 | L | **Converges.** Every loop runs out of work: no invocation, recheck or request stays offered or in flight, and no effect stays admissible. | TLC |
| L2 | L | **Reactive.** The newest run of every unfinished case that exists becomes current in its premises. | TLC |
| L3 | L | **DoneIsDecided.** A done, current run of a settled case is accepted, and its case is finished if it asked to end. A current timed wait of a settled case is accepted. A run that executed a step afresh and agrees with the seal another run's execution got is re-run once first (K2), so the property is stated for a case that has a run left under the model's bound. | TLC |
| L4 | L | **Settles.** No effect and no undo stays `attempting`, and none stays admissible between two attempts. The gate takes its `attempt` step for an effect only while a worker that serves the effect's action is connected, so this is where H8's worker is needed: with no such worker an idle effect stays admissible and unsent, and an `attempting` one that may have run ends `unknown` when its window closes. | TLC |
| L5 | L | **EntitledIsAdmitted.** An idle effect that is valid, uncontested, and whose key is free, held only by an effect that has ended or an orphan it updates, by the `failed` or `unknown` effect it reissues, or by a `failed` effect while an operator's resolution names it, is attempted. | TLC. Lean `reissue_admissible` |
| L6 | L | **OrphanIsUndone.** An orphan with an undo whose askers are decided is compensated, unless its undo ended `failed` or `unknown`. | TLC |
| L7 | L | **SagaEnds.** An undo reaches a final state when every case that owns its target stands on a run that names the undo, every other asker is decided, and the target is next in the undo order. So a run that awaits `ctx.undo()` does not stay pending on it. | TLC. Lean `all_declarers_ask_no_wait` |
| L8 | L | **UndoWaitEnds.** A case does not stay on a run whose `ctx.undo()` waits only for effects that are `attempting`, or idle and entitled in the sense of L5. | TLC |
| L9 | L | **UndoneIsReissued.** A case that did not declare the undo does not stay on a run that maintains an effect the engine compensated. It runs again and declares the next issue, which L5 then admits. A commit is never compensated, so the property says nothing of it. | TLC |
| L11 | L | **ObligationIsAnswered.** A commit a standing run of a live case declares does not stay idle once the other effects recorded for its obligation have final states: the run declares the recorded effect, or the gate admits the commit (DD37). | TLC, exercised by the configs of G17. Lean `commit_resolves_across_stays` |
| L10 | L | **DecisionFollowed.** A case does not stay on a run that declares an `unknown` effect an operator chose to reissue: it runs again, and the declaration names the next issue, awaited or not (DD28). Checked by the configs that name it. | TLC: `DecideUnawaited`, `CommitReissue` |

## 6. Design decisions

Each is a place where fixes from separate models overlap, conflict, or leave a choice.

**DD1. One deciding fact: the acceptance of a run. The case seal is the acceptance of a run that asked to end (A1 with A2).** `acceptable(c, '')` asks for a case that stands and a latest run that is done. A case seal needs exactly that and the run's own flag `ends`, which is a field of the run and not of the state. So one recheck justifies both, one row records both, and one Settler job writes it. The acceptance of an ending run is final: once the row is written the case is finished. A state "accepted, asked to end, not yet sealed" does not exist. Every relation reads acceptance through `base(c)`, the newest accepted run. `owning` is the runs from the base to the latest. `stale` is its complement. `finished` reads the base, and the latest run of a finished case is its base, so a run recorded after the seal is never read and the question of accepting it does not arise. An acceptance is a stored row, written after a recheck: read as a view over `rollback` it lets a run that was never valid withdraw (`Mut_A2V`, Lean `Ownership.views_only_fix_forgets`), and written at the record it does the same (`Mut_A2`).

**DD2. `settled` does not read acceptance. Acceptance reads `settled`.** A child is settled when the latest run of its standing parent declares it. That run may be pending: a parent that awaits its child must settle it, or neither ever finishes. So settled cannot require an accepted parent run. Acceptance needs a case that stands, which needs a settled case, and this keeps the Lean result that an unsettled child withdraws nothing. The dependency runs one way and adds no cycle to the views.

**DD3. The levels of certainty are one chain, with two gates.** `settled` gates a scope seal. `stands` gates admissions, approvals and acceptance. `decided` gates undo. Each level is one conjunct on the one before (X1). A pending run may have its effects admitted, because awaiting an outcome is how a body waits, so admission cannot need `decided` (`Mut_L1`). It may not withdraw: only an acceptance moves the base, and a pending run that waits on anything but time is never accepted (DD38). An undo needs the case's *current* latest run to be its base and valid, so an accepted withdrawal whose inputs have since changed waits for the re-run (`Mut_L3`).

`decided` is the bar for an undo, and nothing weaker is. A case that withdrew an effect and then waits on an approval that has nothing to do with that effect keeps the undo waiting until its run is accepted (`Mut_L2`). The reason: an undo cannot be taken back, and a pending run that waits on anything but time is one the case has not accepted. This is the reading of the paper's 6.2 ("pending, failed or invalid"). The cost is the liveness under hold of section 11. With `stands` as the bar every property except O5 holds at the bounds of `Tree`, `Order` and `Pend` (`formal/simplify/levels`), so the cost is the cost of O5 and of no other property.

**DD4. The undo wait covers parents (extends C1).** An undo is held while a live declarer of its target is not decided. A child that an accepted parent run dropped is no longer live, so a wait over declarers alone lets the undo run while that parent is re-deciding. The wait covers `askers(e)`: the declarers and, through the child rows of `declared`, every case that declared one of them. The closure reads a stored table only, so it is positive recursion. The wait is a conjunct of the gate and adds no edge to the recursion of `cases`.

The reason: a parent that is re-deciding may declare the dropped child again, and the child then owns the effect again. An undo sent in between undoes work the tree still wants (`Mut_C3`). The cost is liveness: while a parent is pending or rolled back, no effect of a child it dropped is undone.

**DD5. A conflict counts what each case wants, not everything it owns (D1 with K3, A2 and F1).** Counting every owned declaration deadlocks a case against itself. A pending run that changes a version of an effect it awaits holds the old version, since only an acceptance withdraws, and a pending run that waits on anything but time is never accepted. The old and the new version then contend forever. The same happens to a reissue, whose run declares the failed effect and its reissue together. The rule: a case contends with what its latest run names for the key, and only when that run names nothing for the key, with what it holds. Both arms are needed: without the second, a case whose latest run names nothing for the key still holds an idle version, and the other version passes the gate (`Mut_D2`). A version contends only while it is `idle`. Once a version has its `attempting` row, the key's lock decides. Admission does not depend on the validity of another case's runs (`Mut_D1`).

**DD6. Only an idle effect is admissible (needed by F1).** A failed effect yields its key while its reissue is declared, and the run that declares the reissue also declares the failed effect. The key test alone would admit the failed effect again. `admissible` therefore requires `state(e)` to be `idle` (`Mut_F9`).

**DD7. No reservation for an acceptance.** With one runtime and one Settler handler per case, a `reserved` row excludes nobody. It creates the one stuck state a seal can have: a handler that fails after writing it leaves the case out of the queue until a restart. The model has no `reserved` row and no seal recovery. The recheck must still be strictly later than the run's record, which any read after the record is. A design with several runtimes needs an ownership protocol for seals. The Sealer model shows that the `reserved` row is not one, so keeping it buys nothing toward that design, which is out of scope (H2).

**DD8. The gate handler is a function of the outbox state (F4 with F5).** Each step reads the state it acts on under the key's in-process lock, and no second code path acts on a row it read earlier. Two states are not final and each names its step: `idle` is attempted when admissible, `attempting` without a fresh request is uncertain. Recovery and the sweep are the handler started at whatever state the outbox holds. With one runtime the owner token carries no rule.

**DD9. The attempt count is read at a refusal. The window is read before an uncertain request (F3 with F6).** The two bounds never meet. A clean `retryable` refusal is durable as a `retryable` row while `attempts` is below `max_attempts`. An uncertain effect is sent again while its window is open, and no test of the count stands before that request, because the alternative is `unknown` for an effect that was never sent (`Mut_F3`). A refusal after an uncertain attempt reads the count like any other, and ends `unknown`, not `failed`.

**DD10. The idempotency class is a window length, and `max_attempts` counts over the whole life of an effect ID.** An effect has one parameter for uncertainty, the length of its window. With a window of 0 an uncertain effect ends `unknown` at once, which is the rule for a `NotIdempotent` action (`Mut_W`). A `retryable` row is written only for an effect that is not dirty, so every request before it was refused and the target saw no write. Timing the window from the first `attempting` row after that row is therefore safe, and an effect that was refused, left idle for longer than `ttl` and attempted again does not read its old rows as a closed window. The count has no restart: an effect that was refused, dropped and declared again continues its count. A fresh budget needs a new effect ID.

**DD11. Acceptance is the one job of the Settler, for a scope.** The acceptance of a run's body and the seal of a scope have the same shape, a recheck and one row of `accepted`, and the same reader, the ownership views. Running both in the per-case handler gives B2: an acceptance and a scope seal of one case never overlap. A scope seal stays a row of its own and is not read off the acceptance of a body: a step is sealed for a run whose body is rolled back and not accepted (witness `W_StepSealedUnaccepted`), which is the run-once contract of a step.

**DD12. A scope seal requires a settled case.** K4 lists an acceptance as a binding write. The scope arm of `acceptable` checks the scope's reads and `settled`. It does not ask for "the whole run is valid", since a step is fixed by its own reads.

**DD13. An `unknown` effect may be reissued by an operator's choice, and a key is yielded to the reissue alone (extends F1).** An `unknown` effect may have written. It keeps its key so that nothing writes in its place unless a person decides so. `ctx.maintain` or `ctx.commit` declares the reissue only when it reads the operator's decision `reissue` (H9, DD28), and the gate then treats the `unknown` effect as F1 treats a `failed` one. The original effect stays `unknown`. It is never admissible or sent again (G12), which DD6 already requires. The effect and its reissue may both have written, so G4 and G5 leave a replaced effect out. That is the cost the operator accepts.

The key of an `unknown` effect is yielded to the reissue alone, for every reader. Otherwise, while the reissue is declared, another version of the key, declared by another case and chosen by a conflict resolution or by `on_conflict="first"`, takes the key of an effect that may have written, and no operator chose that (`Mut_F10`). A conflict resolution does not open it either (`Mut_FRU`): the resolution answers "which version", and the question an `unknown` effect asks is "did it write", which `Client.decide` answers.

**DD14. `on_conflict="first"` is proved in Lean and not checked by TLC.** The policy orders `wants` by `ready_at`. The Lean result `Conflict.fixed_first_safe` carries over to the pool of DD5. The clock of the TLA+ spec is read by timers only, so no config exercises the policy. The gap is accepted: the policy is a static rule over one state, which is what the Lean file covers.

**DD15. An undo is an effect, with every rule of the gate.** A clean `retryable` refusal of an undo is durable as a `retryable` row and counts toward `max_attempts` (F6). An uncertain undo is sent again inside its window (F3). Every `attempting` row of an idle undo reads `undo_admissible` (F2). The reasons: an undo with one attempt leaves a confirmed effect that nobody owns in place after one transient refusal (`Mut_UR`). A retry without the read is sent after a case owns the target again, or while an asker re-decides, which K4 forbids (`Mut_UF2`). A refusal kept only in memory is read as a crashed attempt after a restart (`Mut_UF6`). One path for effects and undos also makes the recovery of an undo the recovery of an effect (DD8). An undo that ends `failed` or `unknown` is not started again: its target keeps its key and an operator sees it in `stuck_compensations`.

**DD16. A finished child keeps its effects when its parent drops it.** The case seal is final and names the run whose output the case reported as final. A finished case is therefore a root of `cases`: it exists, is settled, and owns the effects of its sealed run, whatever its parent declares afterwards (S3, S4). A parent's withdrawal reaches an unfinished child and nothing of a finished one. Without the rule a re-run of the parent undoes the confirmed work of a case whose result other cases may have read (`Mut_A4`).

**DD17. The Invoker does not read `due` in its read transaction.** Safety does not need the read (config `Stale`): a run recorded for a case that is not due is recorded rolled back, or is never read. The read would save such runs and would add one view to the read transaction of every invocation. K1 keeps the smaller transaction.

**DD18. No reservation for an effect.** With one runtime (H2) and one handler per key (K5.5), a reservation row excludes nobody: the handler that reads `admissible` is the only writer of the key's rows until it writes the `attempting` row. A reservation would add a state, a second read of `admissible`, and a recovery path for a reservation found at a restart. The read of `admissible` must still be strictly later than the record of the run it reads, which any read after the record is. A design with several runtimes needs an ownership protocol for keys, which is out of scope (H2), as it is for seals (DD7).

**DD19. An effect between two attempts is idle and holds no key.** An idle effect is known not to have written, so the lock has nothing to protect. Holding the key across a `retryable` refusal would add a state, a release row for the retry that is not admissible, and a restart of the count and the window at that row. It would change no outcome: an effect passes the gate while another effect of its key is idle between two attempts only when that effect is not valid or has a conflict (`RetryKeepsKey`, Lean `key_not_taken_from_wanted`), and such an effect is exactly one a hold would release. The first request, a retry, and a request after the effect was dropped and declared again are one transition.

**DD20. A refusal settles nothing about an earlier request.** A refusal may come from a gateway that never reached the target's deduplication. So a refusal that follows an uncertain attempt cannot end the effect `failed` and cannot make it `idle`: the earlier request may have written (`Mut_U`). The spec lets a target refuse a request for an effect it already wrote, and H5 says so. Under an environment where a target that wrote never refuses, the rule cannot be falsified.

**DD21. One table `declared`.** An effect row and a child row are both written at the record, deleted only at archive, and read as "this case once declared that". They differ in a `kind` column, and one statement writes both. The table is stored, not a view over the kept runs: maintenance deletes the run that links two orphans (`Mut_C2`), the run that links a parent to a dropped child (`Mut_C3V`), and a row that died with its run would make a deletion visible (`Mut_C2m`). It is not a function of the IDs either: several cases may declare one effect and several parents one child. Ownership does not read the table. It reads the runs from the base to the latest, which maintenance keeps, so `declared` carries no run version.

**DD22. `compensated` is a view of the undo's `confirmed` row.** The outbox rows of an undo carry the effect it compensates, so the fact is already stored once. Writing a second row for the target needs one transaction with two rows and gives every reader two places to disagree. `state(e)` reads the undo. The view reads a stored row, so it adds no edge to the recursion of `cases`.

**DD23. A seal's output is read from its run, and maintenance keeps that run.** An `accepted` row names a run and a scope. The output of a case seal is the output of the sealed run, and the output of a scope seal is the output that run recorded for the scope. Two seals of one scope with differing outputs have no row to differ in. The price is one retention rule: maintenance keeps every run a scope acceptance names (`Mut_M2` deletes it and S1 fails). The sealed run of a case is its base and its only owning run, so it is kept already. The outcome of an unfinished case is read from its newest done run, which is older than the base once a timed wait is accepted, and maintenance keeps it (M3, `Mut_TO`).

**DD24. A `failed` effect keeps its key, except from its reissue and from an operator's resolution (G15).** A `failed` effect did not write, so no safety property about writes needs its lock: with the hold removed, every other property of section 5 holds at the bounds of `Tree` and `Reissue` (`formal/simplify/gate`, `formal/simplify/scratch/try/d`). The hold is a decision about what a user sees after a failure: no other version of the key runs in its place on its own. Two parties may open the key. The body that awaits the effect, or reads its outcome, sees `failed` and decides, by `reissue=`, whether the key is used again (F1, `Mut_F1`). The reissue may be another version of the key: other args under the same action and business key. `ctx.maintain` takes the error of a `failed` or `compensated` effect, `ctx.commit` that of a `failed` one, and either names the failed effect in `reissue_of`, which the gate yields the key to. An operator who resolves the key for another version hands the key to that version: `yields(f, e)` holds for a `failed` `f` when `resolution[key]` is `e`. `Client.resolve_conflict` is the call, and it accepts a key that has a `failed` effect and no contended version.

G4 and G5 hold with the exemption. G4 counts the effects of a key that are `attempting`, `confirmed` or `unknown`, and a `failed` effect is none of them, so the version the resolution names is the only holder. G5 counts written effects, and a `failed` effect was not written (G6). The exemption is for `failed` only. An `unknown` effect may have written, so a resolution that opened its key would allow two writes that no operator accepted (DD13, `Mut_FRU`). `Mut_FK` removes the hold, and `Mut_FR` opens the key to a version with no conflict and no resolution. Both violate G15.

**DD25. Choices between the proposals.** Where the four proposals differ, this model takes the smaller definition that keeps every property.

- *Ownership reads runs, not a versioned table.* `formal/simplify/scratch` stores one `declared` row per declaration per run version and reads ownership off the rows from the base on, which lets maintenance delete every run but the latest. This model keeps the runs from the base to the latest and stores `declared` without a version (DD21). It needs no second copy of a declaration, and `stale` is the complement of `owning`.
- *`accepted` is a table of its own.* `formal/simplify/levels` writes an acceptance as a case-scope row of `seals`. One table `accepted(run, scope)` holds the body acceptances and the scope seals with one shape, and `seals` keeps only what is outside this model.
- *`idle`, not `open`.* One word for an effect with no row and an effect whose newest row is `retryable`. No `released` row is written (DD19).
- *The undo waits for `decided`.* See DD3.
- *A `failed` effect keeps its key from every version that neither a body nor an operator named.* See DD24.
- *K8 stays a rule.* It restates H6 and adds no step. It stays so that the eight rules keep the numbers of the paper.

**DD26. An undo a case asks for is a declaration. Every owner asks, and the wait leaves the cases that ask out.** `ctx.undo()` declares the undo of an effect its case owns and awaits it. Under the rule for an orphan that undo is never admissible: the target is owned, and the run that awaits the undo is pending, so its own case is an undecided asker. `Mut_E0` removes the asked arm and `Mut_E1` gives it the wait of an orphan. Both leave the saga pending for good (L7). The rule has four parts, and the order is a fifth that the reads of `ctx.undo()` carry.

- *The bar for the case that asks is `stands`.* The undo of an orphan is declared by nobody. The engine infers it from an omission, and only an accepted run omits (K3), so that undo waits for `decided` (DD3). An asked undo is named by a run, as an effect is, and K4 lets a pending run have what it names admitted, because awaiting is how a body waits. So a case asks while it stands and its latest run names the undo. A held declaration of the undo does not ask (`Mut_E4`): a run that was rolled back before the `attempting` row, or a re-run that omits the undo, withdraws the request at no cost.
- *Every owner asks.* Effects are shared by content, so the target may be owned by a case that did not ask. The undo waits while such a case exists (`Mut_E3`). Two sagas that own one booking undo it once both ask.
- *Every other asker is decided.* A case that asked for the target, does not own it and does not ask for the undo may declare the target again. O5 holds for it unchanged (`Mut_E6`).
- *A parent is waited for only through a child that does not ask.* A case that asks stands, so it is settled, so its parent stands on a latest run that declares it. The reason of DD4, a dropped child that a re-deciding parent may declare again, does not apply to a child that exists and stands. Without this part a parent that awaits its child and a child that awaits its undo wait for each other (`Mut_E2`).
- *Newest first among what the asking cases own.* `ctx.undo()` reads what its case has in flight and then `undoable:` newest first (DD29). Both are reads of the run. A case asks only while it stands, so at the `attempting` row of the undo every asking case has nothing in flight and has its target as the newest confirmed entry. The gate has no order conjunct for an asked undo: with the reads in place none can be shown to be needed, and U1 holds without it. A body that passes `compensates=` for an effect it owns, without `ctx.undo()`, chooses the order itself.

The asked undo and the undo of an orphan are one effect: the ID hashes the undo action, the target and `undo_args`, and no case. So the two arms are a disjunction inside one `admissible`, one handler works on the undo's key, and the target is undone at most once (G2, G3), whichever arm admitted each attempt. No exclusion between the arms is needed. A target that a case asks to undo and that then becomes an orphan keeps its undo effect with its outbox rows (witness `W_AskedThenOrphan`).

What the asking case may lose is what any declaration may lose. Its inputs change after the `attempting` row: the undo runs to its end, the target is `compensated`, and a re-run that wants the target sees `EffectUndoneError` and passes it as `reissue=` (DD30). The target is `attempting` or `unknown`: it is not in `undoable:`, and only a confirmed effect is undone (U2). `ctx.undo()` waits for an effect in flight, and for an operator's decision on an `unknown` one (DD29).

The cost is liveness under hold: the undo waits while another case owns the target and while another asker is undecided. L7 states exactly when it is sent.

**DD27. An exception the action body does not classify is the answer `unknown`, for every idempotency class.** The gate's `send` hands an `Act` to a worker, and the worker's `run_act` awaits the action body, which is a coroutine of user code. The SDK observes two instants: before the body starts, and after it returns or raises. It does not observe the body's I/O. A request on a pooled connection raises no audit event, and a body may write through any library. So "the exception was raised before the request left" is not a fact the SDK has, and no rule can read it. What the SDK does know is that the body did not start: a failure to decode the arguments is `permanent`.

Read as `retryable`, an unclassified exception that hides a write makes the effect idle with its key free, or `failed` (`Mut_UK`, G1 and G6). So the answer is `unknown`: the request may have written, the effect is uncertain, and the gate sends it again only inside its window, with the same idempotency key. An `unknown` answer differs from a lost response in one way. It reached the runtime, so it is read against the attempt count like a refusal: with no attempt left the effect ends `unknown` (G16, `Mut_UC`). Without the count a body that raises on every request is sent for the whole window of its action.

Two alternatives were set aside. *A declared default per action* asks the author to promise that no exception they did not think of hides a write, which is the promise they cannot check. The promise they can check exists per type: raise `PermanentError` or `RetryableError`, or list the type in `permanent=` or `retryable=` (DD31). *`permanent` when no request was sent* needs the fact the SDK does not have. A body that wants this outcome for its own preparation code states it: it raises `PermanentError` before its first request.

The cost is an operator's attention. A bug in an action body that raises before any request ends every effect of that action `unknown`, after `max_attempts` requests with a window and at once without one. The operator's decision (DD28) is the remedy: `abandon` or `reissue`, once the body is fixed.

**DD28. An operator's decision on an `unknown` effect is a key, and `ctx.maintain` or `ctx.commit` waits for it by default.** The key is `decision:<effect_id>`. Its value is one of three choices, written once by `Client.decide` while the effect is `unknown`. `await ctx.act(action, args)` on an `unknown` effect reads the key and applies what it finds.

- No decision: the key is absent and the run ends pending. The run is pending, the case stands, and its other declarations are admitted. So the decision follows the one rule for everything a body waits for.
- `reissue`: the call declares the effect under its next issue and returns that issue's outcome once it has one. The gate yields the key to that reissue (DD13). Both may have written. A reissue that ends `unknown` is read the same way, with its own key.
- `done`: the operator found the write at the target. The call returns the result the operator recorded. The effect stays `unknown` and keeps its key.
- `abandon`: the operator gives the effect up. The call raises `EffectAbandonedError`, a subclass of `EffectFailedError`, so the body takes its failure path. The effect stays `unknown` and keeps its key.

The decision is read by the declaring line, awaited or not. A `ctx.maintain` or `ctx.commit` of an effect whose outcome is `unknown` reads the key, and on `reissue` declares the next issue in place of the effect, as the await does. `ctx.outcome` and `EffectHandle.outcome` read the same key: none while undecided, the recorded result for `done`, `EffectAbandonedError` for `abandon`, and the next issue's outcome for `reissue`. So a body that never awaits still follows the decision, and nothing has to wait for it. In the spec the decision is part of the issue key of `e` (`ChoseReissue`), which a declaration of `e` in either mode reads (`DecideUnawaited`, `Mut_DL`, L10).

The per-call argument `on_unknown="raise"` opts out: the call raises `EffectUnknownError` at once, with no read of the decision and no wait. A later `ctx.maintain` or `ctx.commit` of the same effect with the default `"wait"` reads the key as above. The argument exists per call only, and `@action` has none.

H9 holds by the shape of the API and is not a rule an author keeps. One path declares the reissue of an `unknown` effect: `ctx.maintain` or `ctx.commit` applying the decision `reissue` that it read. `reissue=` takes an `EffectFailedError` of a `failed` or a `compensated` effect. It raises `UsageError` for an `EffectUnknownError` and for an `EffectAbandonedError`, which is an `EffectFailedError` by its type and names an `unknown` effect. No call returns a decision as a value, so a body has nothing to construct. `Mut_H9` lets the call reissue without the decision, and G13 fails.

The reissue is declared by the `ctx.maintain` or `ctx.commit` line that names the effect. That line says "this case wants this write, and wants its result". The operator's `reissue` answers that request for the one effect it was asked about, and the SDK forms the next issue from the same action and arguments. So a body names every effect it declares, and no reissue appears that no line of the body asked for. A body that wants to treat the three choices differently from this default uses `on_unknown="raise"` and handles `EffectUnknownError` itself: it may fail, wait on a signal, or escalate. It cannot reissue.

No rule of the gate reads the decision. The gate reads the valid declaration of the reissue (F8, F10). An `unknown` row never changes (G7), so `done` and `abandon` rewrite nothing in the outbox, and the effect is still listed for an operator. An effect taken as `done` is not `confirmed`: it is not in `undoable:` and no undo is sent for it.

**DD29. `ctx.undo()` waits for what its case has in flight.** `undoable:` lists confirmed effects. A saga that read it while an effect it never awaited was `attempting` would finish with nothing left to undo, and the effect would confirm afterwards and stay in place. So `ctx.undo()` reads first what the case has in flight, and the run ends pending while that set is not empty. Three kinds of effect are in it.

- *An effect the case owns that is `attempting`.* A request for it may write. The gate ends every attempt (L4), so this wait ends.
- *An idle effect that the calling run names.* The run stands, so the effect is valid and the gate may attempt it for this case at any time, also after the saga ended. The wait ends when the effect is attempted and reaches a final state (L5 says when), or when a re-run stops naming it.
- *An effect the case owns that is `unknown` and has no decision.* The effect may have written. The default for an `unknown` effect is to wait for the operator (DD28), and a saga that reported "undone" over a write nobody looked at would hide it. The wait ends at the operator's decision, whichever it is.

An idle effect that only an earlier owning run named is not in the set. It is held: no request starts for it on the word of this case (O4), and the acceptance of the run withdraws it. Waiting for it would never end (`Saga` reaches it: witness `W_UndoWaitsFlight` is the named case, and the held case lets the saga end).

After the decision `ctx.undo()` does not undo the `unknown` effect, whatever the choice. `done` means the write is at the target, and the engine still has no `confirmed` row for it. Undoing it would send an undo for an effect the outbox does not have confirmed, which U2 forbids, would make `compensated` a state of an `unknown` row, which G7 and G13 read as final and as holding its key, and would make a rule of the gate read `decisions`, which none does. So the three choices are handled alike: the effect stays `unknown`, keeps its key and is listed by `Client.unknown_effects()` with its decision, and the operator who chose `done` for an effect of a case that is undoing reverses the write by hand if it should go. `abandon` and `reissue` leave nothing the engine knows of. `ctx.undo()` declares no reissue: only `ctx.maintain` or `ctx.commit` does (H9).

The order of an asked undo follows from the same reads (DD26). U3 states what holds when a saga ends. `Mut_E7` removes the wait, `Mut_E8` the wait for a decision, and U3 fails for both.

The cost is liveness. A saga waits for an idle effect its run names for as long as the gate holds that effect: a conflict, a pause, a budget, a key another version holds. It waits for a person when an effect it owns is `unknown`. L8 states when the wait ends on its own.

**DD30. A maintained declaration of a compensated effect declares its next issue, unless the case asked for the undo.** An effect ID hashes the action, the key, the arguments and the issue. A body that declares the same content again computes the same ID, and a compensated effect is never attempted again (DD6). So a case whose data returns to an earlier value, an order recalled, released and recalled again, declared an effect that could not run, and a body that did not await it saw nothing.

The rule is a read. Every declaration of an effect reads the key `issue:<case>/<effect_id>`, and the run declares the issue the key gives, with `reissue_of` set to the issue before it. The key moves past an issue that is *released* to the case: the issue is `compensated`, and `declared` has no row of the case for its undo. The ID of the next issue is the ID `reissue=` forms: the same action, key and arguments with the issue number one higher. An explicit reissue and this one are the same effect.

- *Which run declares it.* A run that read the issue `compensated`. Its snapshot is at or after the undo's `confirmed` row, so the run is newer than the compensation by construction (U4). A run that read earlier declared the compensated issue. Its read of the key stops matching when the undo confirms, so it is rolled back, and its re-run declares the next issue (L9). No stale run causes a request.
- *No run needs an acceptance for it.* The next issue is an effect like any other: its first `attempting` row needs a case that stands and whose latest run names it (K4, O4), the settle window, and a free key. A pending run's effects may be admitted (DD3), and a body that awaits the effect is pending until the effect has an outcome. A bar of "accepted" would leave that body waiting for an effect that waits for its acceptance. The acceptance that matters lies before the compensation: an effect is undone as an orphan only after an accepted run of every owner omitted it (O2).
- *A flap sends nothing twice.* A case that declares the effect again before the undo's `attempting` row owns it again, the undo is not sent, and the issue stays (witness `W_UndoWithdrawn` in `Recall`). A case that declares it again while the undo is in flight keeps the issue until the undo confirms and then moves to the next one (`W_IssueTurned`): one undo and one request, and the end state matches the data. A case that declares the next issue and drops it again before its `attempting` row sends nothing (`W_IssueDropped`). The settle window of the action applies to the next issue from its own first declaration.
- *A case that asked for the undo keeps the issue.* A saga's `ctx.undo()` compensates effects that the same body declares on every run. Its next run declares them again, on the same lines, and finds nothing left to undo. With the next issue declared there, the saga would send what it had just undone and undo it again. The undo a body asked for is known to the body, so its declaration of the target means what it meant before. The undo the engine inferred from an omission is not, so a declaration after it is a new request. The test is the stored row: the case declared the undo (`Mut_R2`). Such a case awaits the compensated issue, gets `EffectUndoneError`, and passes it as `reissue=` if it wants the effect again. Voiding draws the same line for a step (paper, 3.5).
- *An awaited effect.* `await ctx.maintain(...)` awaits the issue the run declared. For a released issue that is the next one: the call is pending until it has an outcome and returns its result. It raises `EffectUndoneError` only for an issue that is compensated and not released, so only in a case that asked for the undo. No run is told "undone" about an effect that the engine then sends for that same declaration.
- *Keys, conflicts and the undo order.* A compensated issue holds no key (K5.4), so the next issue takes the lock at its `attempting` row like a first version. It is a version of the key like any other and contends with an idle version another case wants (DD5). It has its own `confirmed` row, later than every row of the issue before it, its own undo and its own row in `declared`. The undo order reads those (K6). A next issue that is orphaned and undone is released in its turn.
- *`failed` and `unknown` are not released.* A `failed` effect keeps `reissue=`, the body's decision (DD24). An `unknown` effect keeps the operator's (DD28). `Mut_R3` releases them, and U4 fails.

The key is per case because the test reads the case. Two cases that declare one content may declare different issues of it: the saga that undid issue 0 keeps it, and another case that declares the content gets issue 1. `Mut_R0` removes the rule and L9 fails, `Mut_R1` moves the key before the undo confirmed and U4 fails.

The cost is one read per declared effect. What the rule changes for an author: a body that declares an effect whenever its data says so gets the effect whenever its data says so, each time after an undo with a new request. A refund that was reversed after a chargeback is paid again when the chargeback clears and the body declares it again. A write that must not repeat this way is committed, not maintained (DD32).

**DD31. `retryable=` on `@action` is the author's promise that a listed exception type sent no request.** It mirrors `permanent=`. An exception whose type is listed is the answer `retryable`: a refusal, read by the answer table like `RetryableError`. With every earlier request cleanly answered it makes the effect idle while an attempt is left and ends it `failed` when none is, and it counts toward `max_attempts`. After an uncertain attempt it writes nothing or ends the effect `unknown`, like any refusal (DD20). Everything the author neither raises as a refusal nor lists stays `unknown` (DD27). The promise is part of H5, as `Idempotent` is: the SDK cannot check that a `ConnectError` was raised before a byte left, and the author of the client can. No rule of the model changes: the list decides which row of the answer table an exception enters by, and the table is as it was. A type listed in both `retryable=` and `permanent=`, or a type in one list that is a subclass of a type in the other, is refused when the action is declared.

**DD32. A write that must not repeat is committed, not maintained.** The question is the author's: if the reason for the write goes away, should it be taken back? A hold on an order, an entitlement, a booking: yes, and each is maintained. A payment, a sent mail, a filed report: no, and each is committed. `ctx.maintain` requires `undo=`, so a write that cannot be taken back is committed by construction. A commit's ID hashes the action, the key, the workflow and the case, with no arguments: it is sent once per case and business key, never undone, and never redone after it was sent (E6, `commit_not_redone`). A `failed` commit did not write, and the body may reissue it with `reissue=` under its next issue (`failed_commit_reissue`). A body that wants a sent committed write again in the same case cannot have it, and a new stay of the row is a new case that can. No flag of the action remains, and a declaration of an effect the engine undid always gets its next issue.

A commit declared again with other arguments is the same effect with different content. The engine records a notice and keeps the effect it sent. A body that varies a commit's arguments usually reads a cases view whose rows never leave, so a case that should end does not.

**DD33. Committed is a stored row.** The first engine read "committed" from the runs: an effect is committed while it is sent and some recorded run declares it with mode commit. Two faults follow. A run that was rolled back and never valid commits what it declared, if any other case sends the effect. And maintenance deletes runs, so it can take a commitment back. Either way the set of committed effects is not monotone, and an effect committed at one instant is undone at a later one (`Mut_CA`, `Mut_CD`). The model reads one table, `commitments`, written in three places (K9).

- *The admission of a commit.* The gate writes the row with the effect's first `attempting` row, when a standing run declares it with `ctx.commit`. From the request on the effect is a fact: no later run, departure or stop takes it back.
- *A conversion.* An effect past the gate, maintained so far, that the latest run of a case that stands now declares with `ctx.commit`. The runtime records it while no undo of it, nor an update that replaces it, has started. Without that test a commit recorded while the undo is in flight is compensated when the undo confirms (`Mut_CV`). The run stands for the reason an admission needs it to (K4): a commitment is never taken back, so a run that was recorded rolled back, or failed, converts nothing, and its re-run decides (`Mut_CS`, C3).
- *A commit time.* A maintained effect with `commit_after` or `commit_at`, once the time passed, while an owning run of a live case, done or pending, declares it, under the same test for an undo (`Mut_CD`). The rule reads owning runs only, so maintenance changes nothing it reads (M1). A case that stops declaring the effect before its time withdraws it, and its undo runs.

The order of the test and the undo is the order of their rows: an undo's `attempting` row and a commitment exclude each other for one effect, because each is written only while the other is absent. The test is the same row K6 reads: the undo case exists only while the target is an orphan, and a committed effect is none.

**DD34. Business keys among live cases.** A key is a lock for the effects of live cases. An effect that has ended, `confirmed` or `failed`, committed or declared by a finished case and owned by no live unfinished case, holds no key (E5). Two tickets that refund one order at once conflict, and an operator chooses. A second ticket after the first ended refunds again, and the provider refuses what it cannot pay. A commit's ID names its case, so the two refunds are two effects. `Mut_EK` keeps ended effects on their keys, and a later case waits for good (L5). `ended` excludes an effect from `versions` too, so a finished case's effect never conflicts with a live case's version.

*Ended is recorded when it is used.* `ended_now` is a function of what the cases declare, and it can turn false again: the case of a committed effect declares the effect again after an accepted run dropped it, or a child that owns it exists again once its parent declares it again. If another version took the key in between, two effects would hold one key (`Mut_ES`, `Mut_ESC`). So the admission of an effect records, with its `attempting` row, every other effect of its key that has ended at that read, and a recorded effect holds no key from then on. The record is written exactly when the fact was relied on, so it needs no sweep and no second writer, and it has the shape of the replacement an update records (DD35). The other choice was to leave committed effects out of G4 and G5. It was not taken: a committed effect of a live case that is `attempting` or `confirmed` is the lock that makes two cases committing one key at once conflict, and a G4 without committed effects no longer states that. With the record, G4 and G5 are the formulas they were, over a relation that only grows once another effect holds the key. What a recorded effect loses is its lock, not its outcome: it stays `confirmed`, committed and owned by any case that declares it again.

**DD35. An update is chosen at its admission.** The engine first read `updates` when it executed an effect, and again on a restart. Between admission and execution a case may declare the replaced effect again: it is owned, `updates` no longer names it, its key comes back, and the effect admitted as an update runs as the action, while the replaced effect holds the key (G4). A retry after a restart may call the action where the first attempt called the update. The model records the replaced effect with the admission and keeps it until the update ends: the replaced effect holds no key while the update is in flight, and the update's confirmation compensates it whatever the cases declare. A case that declares it again declares its next issue (DD30). An undo case is not formed for an orphan while a live case declares another version of its key: the orphan is updated, not undone (`Mut_UP`, U6).

That preference does not exclude the two for good. With two cases on one key an undo can be in flight when the other case declares the version, and the case that declared the version can drop it while the update is in flight. So each reads the other's outbox rows. An effect whose undo is `attempting` or `unknown` is not updated: the version waits, and runs as the action once the undo confirmed. No undo is admitted, for an orphan or asked for, while an admitted update of its target is `attempting` or `unknown` (`Mut_UU`, `Mut_UA`, U5). An undo that is idle after a refusal, or `failed`, wrote nothing (G6), so it keeps no update away.

**DD36. Ending is explicit, and a stop is not an ending.** A done run returns a value, and the case stays live and reactive until its body returns `ctx.end`. The case seal is unchanged: the acceptance of a run that ended. A departed or stopped case did not end. It has no seal, so what it maintained is orphaned and undone, and what it committed stays (E2). A finished case exists whatever its row or a `stop` say, so a stop after an end undoes nothing (`finished_exists`). A finished parent keeps what its child still declares: the effects of the child's latest accepted run. The child stays live and reactive, and its maintained effects stay maintained by it. An accepted run of the child that omits an effect withdraws it like any withdrawal (O2): the effect is an orphan and is undone, or updated in place under `update=`, so a child that replaces one version of a key by another gets the key. What the keep adds is against a stop: a child that is stopped or departs after its parent ended leaves what its latest accepted run declared in place, as the ended parent would have (E4, `Mut_KP`). Keeping every effect the child ever declared would make each of them permanent and leave it on its key (`Mut_KL`, L6). The rule reads the child's base run, which is an owning run, so maintenance changes nothing it reads. The SDK refuses a run that returns `ctx.end` while it maintains an effect in the body, other than one it read as failed or undone: ending keeps nothing by itself, so a finished case owns only commits from its body, and what should stay is committed with `ctx.commit`, which converts the maintained effect without sending it again.

**DD37. A commit is an obligation with a scope.** `ctx.commit(action, args, *, once_per="row")` does its action once for an *obligation*: `obligation_id(action, business key, scope)`, where the scope is (workflow, row key) for `"row"`, (workflow, case) for `"case"`, and nothing for `"key"`. `"row"` is once for the row across its stays (for a case started by `Client.start` or `ctx.child`, the row is the case), `"case"` once for each stay, and `"key"` once for the business key across cases and workflows. The scope cannot live in the effect ID alone: a commit of args the case maintains keeps the maintained effect's content ID (a conversion), so one obligation may be recorded under an ID that is not its own. So the obligation is a stored fact. A commit intent carries it, the row of `commitments` that records an effect at admission or at a conversion records it with the issue the effect is for the obligation, and `current` serves `obligation:<id>` as the list of entries recorded for it.

- **Resolution.** `ctx.commit` computes its issue as `ctx.maintain` does: 0, or with `reissue=` the issue after the error's (E6). It reads the obligation key without waiting. An entry for its issue: the run declares that effect, with the arguments it was sent with, and nothing is sent for other arguments, which the notice reports. No entry: it converts an effect the case maintains with the same identity, or else it declares the obligation's own effect for the issue, `commit_effect_id(obligation, issue)`. So a plain `ctx.commit` names issue 0 in every stay and every case of its scope, and a body that reissued a failed commit and a returning row that runs the same body follow one chain (`commit_resolves_across_stays`).
- **Gate.** The gate admits no commit while another effect recorded for its obligation is `attempting` or `confirmed`, or `unknown`, with the exception DD13 has for keys: an `unknown` effect yields to its reissue, the effect a valid run declares with `reissue_of` naming it after an operator chose `reissue`. A `failed` effect did not write and holds nothing (`commit_admissible_obligation_free`, `failed_holds_no_obligation`). The record appears when the commitment is written, which at admission is after the recheck, so a run that read it absent is rolled back once, declares the recorded effect and settles. It releases nothing.
- **Why both.** The resolution alone races: two stays, or two cases of a `"key"` obligation, that read the key before either is recorded each declare an effect. The gate alone leaves the later one idle for good, since nothing sends it. With both, at most one effect of an obligation writes (`OnceObligation`, G17), and a commit a standing run declares gets an outcome once the other effects of its obligation have theirs (`ObligationIsAnswered`, L11). In `Return` the resolution alone already stops a second admission, so `Mut_OG` turns off the gate condition and the resolution together and violates G17. `Mut_OR` turns off the resolution and violates L11, and `Mut_OU` drops the exception for an operator's reissue and violates L11.

Not for `ctx.maintain`: its identity is its content, and the gate allows one effect per key among live cases whatever the ID. A workflow that needs two effects on one object puts what tells them apart into `key=`.

In the spec, the effects in `Obl` share the one obligation "o" (`Obligation`, `Recorded`, `OblEntry`). A plain commit of the obligation reads the effect recorded for issue 0 (`ob`) and declares it in place of its own (`Subst`, rule OR), and `OblBlocked` is the gate condition (rule OG, with OU its exception).

**DD38. A run that waits only for time is a decision.** A *timed wait* is a pending run whose `suspended_on` holds only `after:` keys, each read with a `fire_at` later than the run's `read_at`. Its deadline is the least of those `fire_at`. `acceptable(c, '')` accepts it as it accepts a done run: the latest run of a case that stands, is not decided and not finished. Nothing else about acceptance changes. One Settler handler per case rechecks in a transaction strictly after the record, the run must be current then (K7), and the write that follows reads nothing, so an acceptance stands on its recheck, as a seal does (section 11, "The residue after a read"). Once `base(c)` is that run, the existing rules do the rest. What the run declared before the wait stands, as it did while the run only held it (DD3). What earlier runs declared and this run did not reach is withdrawn as any omission is: an unsent effect has no valid declaration left, a confirmed maintained effect is an orphan and is undone or updated, a commit stays, and a child no owning run declares stops existing. The case stays live and unfinished, and its reads stay live, so it runs again when a timer fires or a premise changes. It is `decided` while the accepted run is its latest run and stands, so an undo that waits for it as an asker (K4, C1) may be sent then. Its outcome does not change: a waiting body returned nothing (`outcome_survives_wait`).

Why it is sound. A run's declarations are a function of its reads. A done run is a decision because nothing of the body is left to run. A timed wait has something left, and it cannot run before the deadline: the only keys the run waits on are timers, and a timer key is absent until the clock reaches its deadline. So until then every re-run on the same snapshot, apart from those timers, declares exactly what this run declared, which is what the body that reads `fired` at the same place and returns when it is false declares (`wait_declares_as_fired`). The hold exists to avoid withdrawing what the next answer would declare again, and before the deadline no answer can. The argument is about the keys the run waits on and no wider. A premise, another timer the body read with `fired`, or `ctx.now` may differ in a later run and bring a withdrawn effect back before the deadline. Each such run is a new decision on its own snapshot, as after any done run, and O8 is stated for the snapshot, not for premises (`SleepTwo`).

What keeps the hold. A run whose `suspended_on` has a key that is not an `after:` key: an observation, an approval, a child's result, an event, an outcome, a decision, a row, or a `race:` key, which can arrive at any moment (`mixed_wait_not_acceptable`, `SleepMixed`, `Mut_TN`). And a run whose `after:` key carries a `fire_at` at or before its `read_at`: its record makes the key present, so it is rolled back and its re-run goes on past the wait (`past_due_wait_rolled_back`, `SleepPast`). With the recheck in place the second test excludes no run the recheck would accept (`SleepPast` with `TP` off holds). It stays in the rule because the response, `run_step` and `why` judge a run without a recheck, and `Mut_TP` shows what it prevents once a reader skips the recheck. The test is on the final `suspended_on` of the response, which holds every wait of a `ctx.all`, a `ctx.first` or a `Toolbox.call_all`. The rule applies wherever the wait is, in the body, a step or an iteration: the suspension ends the run, and what is accepted is the body of the run, scope `''`. The scope the wait is in has not ended, so no seal of it is offered.

Deadlines. A body that awaits a timer and then declares loses what it declared after an earlier firing when the deadline moves ahead of the clock. The first re-run still reads the key present, since `current` serves it by the old deadline, goes on and is done, and its record moves the key, which rolls it back before any binding write stands on it. The second re-run reads the key absent, is a timed wait, and is accepted: the effect is undone, and declared again under its next issue once the clock reaches the new deadline (DD30, `SleepLater`). A deadline moved behind the clock costs one extra run and withdraws nothing (`SleepPast`). A timer that fires while the run is in flight leaves the run rolled back at its recheck, and it is not accepted. A timer that fires between the recheck and the write is the residue of the recheck: the row is written, the case is already due, and the undo of what the wait omitted waits until the re-run is decided (`SleepFlight`, O5). A timed wait is not done and never ends its case: the case seal is the acceptance of a done run that returned `ctx.end`.

The engine. The SDK states the rule in its response, `sleeps_until`, the least `fire_at` exactly when every key of `suspended_on` is an `after:` key read with a `fire_at` above `read_at`, and `verify_invoke` refuses a response whose field differs. The views read `runs.sleeps_until`: the arm `wait` of `sealable` offers the latest run of such a case, and the Sealer rechecks it and writes a row of `accepted` with scope `''`. `base_runs` is per case the newer of its newest done run and its newest run with such a row, and `owning_runs` and `kept_by_parent` read it. `stale_runs` keeps the base run and the newest done run. The undo of an orphan waits for every asker that is not decided (`decided`, `undo_waits`), which reads the table `declared`.

**DD39. A read that is no premise: a peek.** `ctx.rows(view, fields=...).peek(key)` returns the row at the run's `read_at`, or none, as `get` does, and the read is not a premise of the run. It is read at the run's one `read_at` with every other key (K1), and a key the snapshot lacks is fetched at that `read_at` as any read is. It is left out of `live_reads`, so a change to it never puts the case in `due` (K2), and out of every recheck: the acceptance of a run, a case seal and a scope seal (K7). A key a run both reads and peeks is a premise. In a step or an iteration a peek belongs to the scope like any read, and a sealed scope's output is fixed with what it peeked. A peek never suspends, so it decides nothing about a timed wait (DD38), and O8 compares the peeked rows with the rest of the snapshot. It is to data what `ctx.now` is to time: a value of the run's instant that the engine does not watch, which H3 already allows. No rule reads a peek, so no rule is added that an implementation could drop, and the wrong implementation, a peek that is a premise, only makes a case run more: there is no mutation. What the primitive gives up is stated as a property that is false of the model, `FollowsPeek`, "the peeked value of the standing run is the current one", and its trace is the hazard of section 11 (`Peek_Lag`). The Lean statement is `peek_not_live`.

A declaration reads no outcome. A maintained declaration reads the issue key of its effect (DD30), whose value moves only when the issue does, never the effect's outcome. Otherwise a body that peeks a row and maintains an effect that writes that row would run again at each confirmation, peek the new row and declare another version without end. The engine serves the key per effect, as `released:<effect_id>` (section 9, K6 change 8). A body that reads the handle or the outcome of an effect follows it as a premise, and so does the conversion of a maintained effect by a commit, which reads the maintained effect's outcome itself.

**DD41. A peek holds while its run continues.** A case runs again for two kinds of reason: a premise changed, or something its pending run waited on arrived (an answer, an approval, an outcome, a timer). A run of the second kind continues the decision the waiting run was making. Read at its own `read_at`, a peeked row that changed in between changes what the body computes before the wait, so the requests of the calls it already made change, their recorded answers no longer match, and the model is asked again from the first changed request. A row that changes faster than an answer arrives keeps the run from ever passing its first call, and an approval given on what a model proposed is asked again when the model proposes again. Each is a re-decision caused by a row the author marked as no reason to re-decide.

The rule. Let `p` be the latest run of the case, pending. A premise of `p` has *moved* when its current value differs from the value `p` recorded, it is not a key `p` waited on (its `suspended_on`), it is not the `sealed:` or `checkpoint:` key of a scope `p` ended, and it was not made in a scope that has been sealed since. A peek `p` made of a key in scope `S` *holds* when no moved premise was made in `S` or a scope inside it. The next run's peek of that key in `S` returns the value `p` recorded there, and is recorded with that value and with the run that first saw it. Any other peek is read at the run's own `read_at`. So a peek in the body holds while no premise moved: the run continues `p`. A peek in an iteration holds while the iteration's own premises did not move, whatever the body read: a message that arrives for a later turn while this turn waits on a model changes the body's read of the events and leaves the turn's peeks held. The first peek of a key in a new step or iteration has no value to hold and is fresh, and a run whose premises in the peek's scope moved peeks it fresh. A peek holds until a premise of its scope changes.

A key read both in an iteration and in the body is recorded once, in the body, so its change does not count for the iteration's peeks. The iteration then runs again with the key's new value beside the held peek: the requests it builds from that key change, and those it builds from the peek do not.

Why not resume at `p`'s `read_at` for every read. The awaited key was absent then, so a continuation reads it later in any case. A premise that changed makes `p` invalid, and a continuation at `p`'s instant would finish a decision that is rolled back. A premise that did not change reads the same at either instant. Reading at an earlier instant needs the engine's indexes to keep history for as long as the longest wait. Peeks are the only reads for which the earlier value helps, and their values are already recorded with `p` (K1), so they are carried rather than read again.

What it gives up. A run's reads are no longer all of one instant: a held peek is older than the premises read beside it, and a peek and a premise derived from one source row may disagree within the run. This is the lag DD39 already accepts, between a run and the present, seen inside the run. After a long wait the held value is as old as the wait. No rule reads a peek, so no validity, acceptance, ownership or gate rule changes, and every property of section 5 holds unchanged (`PeekAwait`). The property the rule adds is **PeekHoldsOnContinue**, an action property: a run of P begun while the peek of the newest run of P holds, peeking where it peeked, sees the value it saw. A peek in the body holds while that run is continued (`PeekAwait`), a peek in S while y, the read inside S, did not move, whatever x did (`PeekStepAwait`). `Mut_PH` reads q afresh in every run and `Mut_PS` holds a peek in S by the body's rule, and each violates it. The Lean statements are `holdsOf_outside` and `continue_holds_peeks`.

**DD42. A recorded transition is reused only while its witnesses hold.** A reactive loop (`ctx.loop(..., transition=...)`) is a sequence of transitions, each a deterministic function of its index, its input state and the values of the keys it reads. A completed transition is recorded as a leaf: its position, input state, every key it read with the value it saw (absence included, and the keys read by loops nested in it), its output state, and whether it stopped or must run on every execution (a peek or an approval: it is forced). A later run of the case reuses the leaf at its position when its input is the current state exactly and every recorded value is still current, and runs the transition otherwise. A forced leaf always runs. Reuse is a cache: a recorded run is valid exactly while every leaf it uses holds, so a write that lands between a worker's read and the record leaves a run that fails its recheck (K7), and nothing is admitted from it. A leaf owns nothing: only the run's decision, admitted by the gate, declares an effect, and only a seal makes a decision final. Maintenance keeps every leaf the latest run or a retained seal reaches. `Replay.tla` checks these rules on a loop of four transitions over two keys and a nested key, with writes, reuse, recording, the gate, a seal, a dropped loop and maintenance. `Replay.lean` proves that the incremental evaluation equals the cold one, for any recorded leaves the transition recorded under some world (`incr_eq_cold`).

**DD43. A published event keeps its position.** Producers submit events to a case's stream, and the runtime, the single writer of positions, publishes each producer's events in the order it sent them, at the end of the stream. Concurrent producers are linearized in either order, and the choice is kept. Once a snapshot holds positions [0, n), every later snapshot holds the same events there. Recovery after an uncertain commit reads the published stream and publishes only what is missing, so an event has one position. A race on the stream compares the acceptance time of the event at position 0 with the deadline, strictly. The timeout closes only when nothing accepted is still unpublished (the `publishing_cases` barrier), so an event accepted before the deadline is never published after the race closed on the timeout, and the race outcome is recorded once. `Publication.tla` checks these rules.

## 7. Open questions

None.

## 8. The counterexamples of the record models

Each is unreachable in `Model.tla`. The mutation configs switch one rule off and show the property fail.

| Counterexample | Source | Property | Rule that excludes it |
|---|---|---|---|
| A run recorded after the case seal owns the case | Sealer C1, C2. safety.md 1 | S2, S3, S4, S5 | K1, K3: the latest run of a finished case is its base (A1). `Mut_A1`. Lean `late_record_invisible` |
| The late run suspends and withholds the sealed run's effects | Sealer `Pending_asis` | S4 | K3: the same (A1). Lean `finished_decided` |
| A run that executed S afresh stands against the seal of S | Sealer C3 | S6, S5 | K2: the absent seal read stays live (B1). `Mut_B1` |
| A case seal and a step seal cross between recheck and write | Sealer C4 | S6 | K7: one handler per case (B2). `Mut_B2` |
| Two differing `sealed` rows | Sealer C5 | S1 | H2: one runtime. K7: an acceptance carries no output, and no run of a finished case is acceptable. Out of scope with two runtimes |
| A done run recorded invalid withdraws | Lean `sql_invalid_done_run_withdraws`. safety.md 2 | O2 | K3: only an acceptance moves the base, and a record accepts nothing (A2). `Mut_A2` |
| A rolled back parent run drops a child | Lean `sql_invalid_parent_run_drops_child` | O3 | K3 (A2). `Mut_A2`, `Mut_A2V` |
| A run never valid withdraws once superseded | Lean `views_only_fix_forgets` | O2 | K3: acceptance is a row written after a recheck, not a view (A2). `Mut_A2V` |
| `stale_runs` deletes the run that still owns | Lean `stale_runs_must_follow_rule` | M1 | Maintenance: `stale` is the complement of `owning`. Lean `maintenance_invisible` |
| A sealed-scope effect is admitted for a rolled back run | Lean `sql_fixed_effect_admitted_for_invalid_run` | O4 | K4: one `stands` for body and scope effects (A3). Lean only |
| An unsettled child's dropped effect is undone | Lean `sql_undoes_for_unsettled_child`. safety.md 3 | O2, O5 | K7: acceptance needs `stands`, which needs `settled`. K4: `undo_admissible` (C1). `Mut_C1` |
| Maintenance deletes the run that orders two undos | Lean `maintenance_loses_order`, `keep_linking_runs_misses_shared_effects`. safety.md 5 | U1, M1 | K6: the order reads `declared` (C2). `Mut_C2`, `Mut_C2m` |
| A conflict resolves itself while one declarer is rolled back | Lean `written_admits_contested`, `written_first_flips`. safety.md 4 | G11 | K5.1: `contended` reads `wants` (D1). `Mut_D1`, `Mut_D2` |
| A revisit handler re-declares its orphan and `cases` oscillates | Lean `loop_never_converges`, `twin_oscillates` | R1 | H7, enforced by the SDK and a recursion limit (E1) |
| `reissue=` after a failure never runs | Gate `reissue`, `reissue_dead`. safety.md 6 | L5 | K5.4 (F1). `Mut_F1` |
| A retry is sent after the effect was withdrawn | Gate `retry` | G10 | K5.1: a retry is an attempt of an idle effect and reads `admissible` (F2). `Mut_F2`, `Mut_UF2` |
| A released effect reads its old rows as a crash | Gate `retry_naive` | G8 | Structure: no release row exists. Uncertain needs the state `attempting`, and a `retryable` row makes the effect idle. `Mut_F6` for the row |
| Recovery never re-sends an `Idempotent` effect with `max_attempts` 1 | Gate `idem_sent` | G9 | K5.3: the count is not read before a request (F3). `Mut_F3`, `Mut_UF3` |
| The sweep writes over `confirmed` | Gate `solo`, `sweep_final`, `sweep_stale` | G7, G5 | K5.5 (F4). Both steps act only on `idle` and `attempting`. Lean `attempt_keeps_final` |
| Recovery frees the key between `released` and the reserve | Gate `sweep_gap` | G5, G7 | Structure: no reservation and no release row. Recovery writes no row of its own (F5) |
| A clean refusal is forgotten in a crash | Gate `resume`, `unknown` | G10, G8 | K5.2: the `retryable` row (F6). `Mut_F6`, `Mut_UF6` |
| The window closes between its check and the request | Gate `window` | G3 | H5 with its slack, K5.3 (F7). `Mut_W` for the window itself |
| "At least one attempt per admitted effect" | Gate `attempt`, `nonidem_sent` | L4, G9 | Not a property. L4 and G9 replace it |
| Two runtimes adopt one effect | Gate `adopt`, `nofix` | G2 | H2. Out of scope |

## 9. Refinement map

For each rule: what implements it, and what in today's code changes. `views/` is `src/mz_workflows/runtime/sql/views/`, `rt/` is `src/mz_workflows/runtime/`.

### K1 Record

- **Tables.** `runs`, `intents`. New: `declared(workflow, case_id, kind, ref)`, `kind` being `effect` or `child`.
- **Loop.** `Invoker.run` and `Invoker._record` in `rt/invoker.py`.
- **Changes.**
  1. `_record` inserts one `declared` row per effect intent and per child intent, in the transaction that records the run. It is one `INSERT ... SELECT` over the run's intents.
  2. `effect_declarers` in `views/02_cases.sql` reads the effect rows of `declared` in place of the runs. The `undo:` arm and the archiving guards read it as before.
  3. `Invoker.run` reads no agenda view in its read transaction (DD17). No change.
  4. `Invoker.run` finds the moved premises of the case's latest run (`protocol/held.py`, `moved`) from its recorded premises, `suspended_on` and ended scopes, the warm snapshot and `seal_state`, and passes the peeks that hold (`holds`) as `InvokeRequest.held`. `_record` writes a held peek with the value held and `ref` naming the run that first saw it (DD41).

### K2 Validate

- **Views.** `current`, `live_intents`, `rollback`, `due`.
- **Changes.**
  1. `live_intents` keeps the absent read of a sealed scope's own `sealed:` key for every run but the one the seal names (the SQL is in `formal/tla/sealer/README.md`, fix 2).
  2. `live_intents` and every reader of "the latest run" read `latest` (see K3).
  3. `current` serves a `sealed:` key and a `result:case:` key from `seal_state` (see K7), and an `outcome:` key from `effect_state` with `compensated` derived (see K5).

### K3 Own

- **Tables.** New: `accepted(run_id, scope, at)`, insert-only.
- **Views.** New: `base`, per case the run of the newest row of `accepted` with scope `''`. `finished` is `base` joined to `runs` where the run asked to end, with the run's output. `latest` is `base` for a finished case and the newest run otherwise. `owning_runs` is the runs of a case with a version from `base` to `latest`. `latest_done` is removed: `base` takes its place.
- **Changes.**
  1. Add `accepted` and `base`.
  2. `finished` in `views/02_cases.sql` reads `base` and `runs`. Its readers are unchanged.
  3. `owning_runs`: the runs from `base` to `latest`. `owned` and `live_intents` have no arm of their own for a finished case.
  4. `stale_runs` in `views/06_operations.sql`: the runs that are not in `owning_runs`, with the existing guard for a run that sealed a scope, read from `accepted`.

### K4 Hold

- **Views.** `unsettled`, `valid_intents`, `held_effects`, `approvals`. New: `standing`, the cases that are settled with a latest run that is neither failed nor in `rollback`. New: `decided`, the cases in `standing` whose latest run is their `base`.
- **Changes.**
  1. `held_effects` requires the owner to be in `standing`, for body and sealed-scope effects alike. `valid_intents` drops `fixed` rows of a case not in `standing`.
  2. New view `undo_waits`: the effects whose askers include a case in `cases` that is not in `decided`. Askers are the positive closure of the effect rows of `declared` through its child rows. Every attempt of an idle undo reads `admissible`, so it reads `undo_waits`.
  3. New view `undo_asks(effect_id, workflow, case_id)`: the cases in `standing` whose latest run has an intent with `compensates = effect_id`. New view `asked_undo`: the `confirmed` effects with a row in `undo_asks`, no row of `owned` for a case outside `undo_asks`, and no case in `cases` and outside `decided` in the closure of DD26. The view has no order conjunct (DD26, DD29). The closure starts from the effect rows of `declared` whose case is not in `undo_asks` and follows child rows to parents that are not in `undo_asks`.
  4. `admissible` admits an effect with `compensates = e` when `e` is an orphan outside `undo_waits`, or `e` is in `asked_undo`. In today's views a compensating effect that a case declares passes with the validity of any effect and no wait.

### K5 Gate

- **Tables.** `outbox` with the rows `attempting`, `retryable`, `confirmed`, `failed`, `unknown`. The row `retryable` is new. The rows `admitted`, `released` and `compensated` are not written. `conflict_resolutions`.
- **Views.** `outbox_heads`, `effect_state`, `key_holders`, `claims`, `versions`, `candidates`, `blocked_admissions`, `admissible`, `stuck_effects`. New: `wanted_versions`. Removed: `eligible`. The gate's agenda reads `admissible`.
- **Loop.** `Effects.handle` in `rt/effects.py`, with two steps, `attempt` and `send`. Removed: `_admit`, `_recheck`, `recover`, `_recover_one`, and the owner comparison of `_adopt`.
- **Changes.**
  1. `effect_state` reports `compensated` for an effect when the newest row of an effect with `compensates = e` is `confirmed`, `idle` for an effect with no row and for one whose newest row is `retryable`, and the newest row otherwise. `key_holders`, `claims`, `orphans`, `voided`, `stuck_effects`, the tie-breaks and the `outcome:` arm of `current` read `effect_state`, leave an idle effect out, and need no join of their own for `compensated`. `_confirm` writes one row.
  2. `wanted_versions`: per case and key, the effects its latest run names, else the effects it owns, left out once they are not idle. The `first` arm of `candidates` and the `conflict` arm of `blocked_admissions` read it. `versions` stays over `valid_intents`.
  3. `admissible` requires the effect to be idle and requires that no effect holds its key against it. Among the holders it leaves out a `failed` or `unknown` effect whose reissue is the effect that asks, while that effect is in `valid_intents`. The intent row carries `reissue_of`, the effect ID it reissues. It also leaves out a `failed` effect when `conflict_resolutions` names the effect that asks for the key. `claims` and `key_holders` keep the holder for every other reader, so a `failed` effect keeps its key against every version but its reissue and the version an operator named (G15). `Client.resolve_conflict(action, key, effect_id)` accepts a key whose holder is `failed`, also when no version of it is contended, and refuses a key whose holder is `unknown`.
  4. `attempt(e)`, under the key's lock, reads `effect_state` of `e`. Idle: it reads `admissible`, and inserts `attempting` if `e` is there. `attempting` and not in the process's set of fresh effects: it compares the window, opened at the first `attempting` row after the newest `retryable` row, against `ttl` minus the client timeout, and inserts `attempting` inside it and `unknown` outside. Any other state: nothing. After an `attempting` row it adds `e` to the fresh set and calls `send`.
  5. `send(e)` removes `e` from the fresh set, calls the action body and writes the answer by the table of K5.2: `confirmed`, `retryable`, nothing, `failed` or `unknown`. *Dirty* is one query: an `attempting` row of `e` directly followed by another `attempting` row. *Left* is `count(attempting rows of e) < max_attempts`. `_ATTEMPTS_SQL` counts every `attempting` row of the effect ID. The answer `unknown` with an attempt left writes nothing, and the handler takes the uncertain case of `attempt` next. A connection that closes with the act in flight, an act with no answer by its timeout, and a worker that fails the item are lost responses: `send` writes nothing and does not read the count.
  6. A `NotIdempotent` action has `ttl` 0. `execute` has no branch on the class.
  7. The recovery pass and the sweep are one query, the effects in state `attempting` that are not fresh, each passed to `attempt`. The agenda delivers the idle admissible effects. No recovery path writes a row of its own.
  8. The budget and rate views read the first `attempting` row where they read `admitted_at`.
  9. `rt/sql/maintenance.sql` reads `effect_state` where it lists the outbox states `admitted`, `released` and `compensated`.
  10. `run_act` in `sdk/invoke.py` answers `unknown` for every exception the body does not classify, whatever the idempotency class (DD27). Today it answers `retryable` for an `Idempotent` action. A failure to decode the arguments stays `permanent`. The docstrings of `Idempotent`, `NotIdempotent` and `OutcomeUnknownError` in `sdk/declarations.py` and `sdk/errors.py` state the one rule.
  11. `@action` in `sdk/declarations.py` takes `retryable=`, a list of exception types, beside `permanent=`. `run_act` answers `permanent` for an exception whose type is in `permanent=`, `retryable` for one in `retryable=`, and `unknown` for any other. `@action` raises `UsageError` when a type of one list equals or subclasses a type of the other (DD31). The manifest carries neither list: the classification runs in the endpoint.
  12. `ctx.maintain(action, args, *, timeout=, reissue=, on_unknown="wait")` and `ctx.commit(action, args, *, reissue=, timeout=, on_unknown="wait")` in `sdk/ctx.py`, and the private `_declare(..., compensates=)` that undo cases use. `reissue=` takes an `EffectFailedError` of a `failed` or a `compensated` effect of the action and business key, with any args (for `ctx.commit`, of a `failed` one only), names it in `reissue_of`, and the call raises `UsageError` for an `EffectUnknownError`, an `EffectAbandonedError` and an `EffectSupersededError`. A declaration of an effect whose outcome is `unknown` reads `decision:<effect_id>` with `on_unknown="wait"`, awaited or not, and on `reissue` declares the next issue (DD28). `on_unknown` is `Literal["wait", "raise"]`. Awaiting the handle of an effect whose outcome is `unknown`: with `"raise"` it raises `EffectUnknownError`. With `"wait"` it looks up `decision:<effect_id>`. Absent: the run ends `pending`. `done`: it returns the recorded result, validated against the action's result type. `abandon`: it raises `EffectAbandonedError`. `reissue`: it declares the effect under its next issue with `reissue_of` set, and treats that effect's `outcome:` key the same way, so a reissue that ends `unknown` reads its own decision (H9, DD28). New in `sdk/errors.py`: `EffectAbandonedError(EffectFailedError)`, with the effect ID, the issue and `decided_by`.
  13. Every `ctx.maintain` looks up `issue:<wf>/<case>/<effect_id>` for the effect ID it computed, awaited or not, and declares the issue the key gives, with `reissue_of` set to the issue before it. An absent key is the issue it computed. The lookup never ends the run pending (DD30). New arm of `current` in `views/03_current.sql`: for a case and an effect, the first issue at or after the effect, along `reissue_of`, whose `effect_state` is not `compensated`, or for whose undo `declared` has an effect row of the case. The arm lists a key only where that issue differs from the effect, and only for effects a live read names, as `world` does. An intent with mode `commit` reads no issue key (E6). `reissue=` with an `EffectUndoneError` forms the next issue as it does for a `failed` effect.

### K6 Compensate

- **Views.** `orphaned` and the `undo:` arm inside `cases`, `orphans`, `stuck_compensations`.
- **Loop.** The undo case is an ordinary case. Its effect passes `attempt` and `send` like any other: changes 3 to 7 of K5 apply to it as they stand. Its `confirmed` row is the compensation of its target.
- **Changes.**
  1. The `undo:` arm joins `declared`.
  2. `cases` gets `ERROR AT RECURSION LIMIT`.
  3. No handler case exists: `ctx.maintain` requires `undo=`, and an action without one is committed.
  4. `stuck_compensations` in `views/06_operations.sql` lists an orphan whose undo is `failed` or `unknown`. No code path starts such an undo again.
  5. The `undoable:` arm of `current` in `views/03_current.sql` gives two lists. `open`: the effects the case owns that compensate nothing and are `idle`, `attempting`, or `unknown` with no row in `decisions`, each with its state and the scopes it was declared in. `undoable`: as today, the confirmed effects with a declared undo, newest confirmed first.
  6. `ctx.undo()` in `sdk/ctx.py`: `_Undo._resolve` reads `undoable:`. It ends the run `pending` when `open` has an entry that is `attempting` or `unknown`, or an `idle` entry that the run declared or whose scope the run reached, or when an effect the run declared has no `outcome:` yet. Otherwise it declares the undo of the newest entry of `undoable` with `compensates=` and awaits it, as today (DD29). The effect ID it computes is the one the `undo:` case computes: `effect_key` takes the action's key fields and `compensates`, and neither takes a case.
  7. The gate change is K4.3 and K4.4: an undo that a case declares for an effect it owns is admissible through `asked_undo` and through nothing else.
  8. The issue key of DD30 is served per effect, as `released:<effect_id>`: present, with `by` set to `undo`, `update` or `decision`, exactly when the effect is compensated by the engine or is `unknown` with the operator's decision `reissue`. A maintained declaration reads it in place of the effect's `outcome:` and its `decision:`, and moves to the next issue while it is present, so the issue it names is `issue(c, e)` folded along the chain by the SDK. The key is per effect, where the model's is per case and effect, and the ledger at the top lists that difference (DD39).

### K7 Settle

- **Tables.** `accepted`. `seals` keeps its `timer:` rows and the `expires_at` of a retained child, which are outside this model, and loses the case and scope rows with their `reserved` and `released` states.
- **Views.** `seal_state`: per (case, scope) the `accepted` row joined to its run, with the output from `runs.output` for scope `''` of a run that asked to end, and from the run's `scope` intent otherwise. `finished` and every reader of a seal read it. New: `acceptable`, for scope `''` the cases in `standing` and not in `decided` whose latest run is done, and for a scope the scope arms of today's `sealable` restricted to settled cases. `sealing` is `acceptable`. The case arm of `sealable` is removed.
- **Loop.** `Sealer` in `rt/sealer.py` and the seal queue in `rt/runtime.py`.
- **Changes.**
  1. Key the queue by (workflow, case).
  2. `Sealer.handle`: recheck `acceptable` for the scope, then insert one row into `accepted`. The handler does not ask whether the run ends the case. Remove the `reserved` row, `_settle`'s `released` row and `Sealer.recover`.
  3. The retention stamp of a case seal goes with the acceptance row of a run that asked to end.

### Operator decisions (H9)

- **Tables.** New: `decisions(effect_id, choice, result, decided_by, note, at)`, insert-only. `choice` is `reissue`, `done` or `abandon`.
- **Views.** `current` serves `decision:<effect_id>` from the first row of `decisions` for the effect, as `{choice, result, decided_by}`. `stuck_effects` in `views/06_operations.sql` lists each `unknown` effect with its decision, if it has one.
- **Changes.**
  1. `Client.unknown_effects()` in `client.py` returns the rows of `stuck_effects` in state `unknown`. `Client.decide(effect_id, choice, *, by, result=None, note=None)` inserts one row. It raises when the effect is not `unknown`, when the effect has a decision, and when `result` is given for a choice other than `done`. The check and the insert are one strictly serializable transaction.
  2. The SDK has no call that returns a decision. `ctx.maintain` or `ctx.commit` reads the key (K5, change 12) and `ctx.undo()` reads whether one exists (K6, change 5). `ctx.decision` and `EffectDecision` do not exist.
  3. The CLI gets `mz-workflows decide <effect_id> reissue|done|abandon`, and `mz-workflows why` names the decision a case waits for, at a `ctx.maintain` or `ctx.commit` or at a `ctx.undo()`.

### K8 Time

- **Changes.** `Database.connect` in `rt/db.py` sets `transaction_isolation = 'strict serializable'`, and the client does the same.

### Maintenance and recovery

- **Statements.** `rt/sql/maintenance.sql`, `Runtime._maintain`, `Runtime.run`.
- **Changes.**
  1. Maintenance deletes from `declared` and `accepted` only when it archives the case, and deletes no run that a row of `accepted` with a scope other than `''` names.
  2. `Runtime.run` starts the loops. `Effects.recover` becomes one pass of the sweep with no age bound.

### Maintain, commit and end (E1 to E7)

`ddir/` is `src/mz_workflows/ddir/`. The Materialize engine decides in the views and the runtime writes what they list. The ddir engine decides in `ddir/engine.ddp`, keeps its grants in program variables, and the runtime logs them. Each change names both. The ddir engine has no maintenance, so the `stale_runs` part of change 5 does not apply to it.

- **Tables.** `stays(workflow, row_key, n, event, at)` with `arrive`, `leave`, `back` and `depart` events, `commitments(effect_id, at)`, and facts of kind `stop`. Two columns are added to `outbox` and `archive_outbox` in `rt/sql/tables.sql`, both NULL except on the first `attempting` row of an admission: `replaces text`, the effect ID the admission replaces by an update, and `ended jsonb`, the array of the effect IDs of its (action, key) that had ended at the admission.
- **Views.** `open_stays` and `stay_changes` in `views/02_cases.sql`, `committed`, `commit_due`, `ended_effects`, `updates`, `case_outputs`, `notices`. New in `views/03_current.sql`: `ended_now`, `ended_recorded` and `update_admitted`.
- **One read per admission.** `Effects._recheck` in `rt/effects.py` reads, in one read-only transaction and so at one timestamp (H1): the row of `admissible` for the effect, the rows of `key_holders` for its (action, key), the row of `updates` for the effect, the rows of `ended_now` for its (action, key), and whether a row of `valid_intents` declares the effect with mode `commit`. It returns all five. `Effects._admit` passes the last three to `Effects.execute`, which writes them with the first `attempting` row and reads none of them again. This read is the one `attempt` makes under K5 change 4.
- **One lock per business key.** `Effects` holds one in-process `asyncio.Lock` per (action, key). `_admit` holds the lock of the effect's own key from the reservation to its first `attempting` row. For an effect with `compensates` it also holds the lock of the (action, key) of its target, read from `effect_state`. `CommitWriter.handle` holds the lock of the (action, key) of the effect it records. Locks are taken in the order of (action, key). With H2 this makes each of the three writes below one step against the other two: an undo's first `attempting` row, an update's first `attempting` row, and a row of `commitments`.
- **Changes the model asks for that the engine does not have yet.**
  1. *Committed is the table (E3, DD33).* `committed` in `views/02_cases.sql` is `SELECT effect_id FROM commitments`. Its arm over `sent_effects` is removed. On the ddir engine `committed` in `engine.ddp` is a program variable: `set committed = committed + commit_grants`, with an output `commitments` that the runtime logs before any later write, as `Seals` logs `seals`, and an input `commitments_restored` that `Store.replay` feeds after a restart, as `seals_restored`. `commit_now` and `committed_at` are removed.
  2. *A commit at admission (CA).* On Materialize, when the recheck stood and its read found a valid intent with mode `commit`, `Effects._admit` inserts `(effect_id, at)` into `commitments` before `execute` writes the first `attempting` row. A crash between the two leaves a commitment of an effect with no outbox state, which no view reads: `orphaned`, `ended_now`, `updates` and the `undoable:` arm each ask for an outbox state first. On ddir, `commit_grants` includes each effect of `admit_grants` that a row of `valid` declares with mode `commit` (the `commits` input, joined on the run), in the epoch of the grant.
  3. *Conversions and commit times (CV, CS, CD).* `commit_due` in `views/02_cases.sql` has two arms and one guard. The conversion arm lists an effect whose `effect_state` is `attempting`, `confirmed`, `failed` or `unknown`, with `compensates` NULL, for which `valid_intents` has an effect intent with `ref` the effect and mode `commit`, of a case that is not in `unsettled`. It does not read `owning_runs` or any run but the latest. The time arm lists an effect whose `effect_state` is `attempting` or `confirmed`, for which an intent of a run in `owning_runs` of a case in `cases`, with status `done` or `pending`, carries a `commit_at_ms` that passed, or a `commit_after_ms` that passed since the effect's `confirmed` row. The guard, on both arms: no row of `commitments` for the effect, no outbox row in state `admitted` that is not released, `attempting` or later of an effect with `compensates` the effect, and no row of `update_admitted` or unreleased `admitted` row of an effect whose `updates` row names the effect. `sent_effects` is removed. `CommitWriter.handle` in `rt/stays.py` takes the lock of the effect's (action, key), reads `SELECT 1 FROM commit_due WHERE effect_id = %s` again, and inserts into `commitments` only if the row is there. On ddir, `commit_grants` is `commit_due` computed the same way from `valid`, `owning` runs, `commits` and `effect_state`, less the effects whose compensating effect is in `granted` or has an outbox state, and less the targets of the `replacements` rows of change 6. `eligible` leaves out an effect that compensates an effect in `commit_grants`, so a commitment and an undo granted in one epoch are never both made. `next_deadline` reads the time arm as it reads `commit_due` today.
  4. *What an undo may be sent for.* The `orphaned` arm of `cases` and `orphans` in `views/06_operations.sql` read `committed` as changed above. No other change: a committed effect is never an orphan (CM), and the `undoable:` arm of `current` leaves committed effects out (CU), as today.
  5. *What a finished parent keeps (KP, KL).* The arm of `orphaned` in `views/02_cases.sql` that keeps an effect of a child of a finished case no longer joins `effect_declarers`. It keeps effect `e` when a child declaration `p` of a finished case, in `declarations`, names a child whose base run has an effect intent with `ref = e`. The base run is the child's newest accepted run: `base` under K3, `latest_done` in today's views. The arm reads no other run of the child, and it does not ask whether the child is in `cases`, so a stopped child's effects stay kept. `updates` in `views/03_current.sql` gets the same test as a `NOT EXISTS`, so a kept effect is not updated. `stale_runs` in `views/06_operations.sql` loses its last clause, the one that keeps a run with a commit-mode intent or a commit time: `committed` no longer reads intents, and the time arm of `commit_due` reads owning runs, which `stale_runs` never lists. It gets no clause for the runs of a child: a base run is never stale. On ddir, `kept_by_parent` in `engine.ddp` joins `ended_children` to the effect `decls` of each child's newest done run, in place of `effect_declarers`, and `replaceable` subtracts `kept_by_parent`.
  6. *An update is fixed at its admission (E7, DD35).* `execute` takes the `updates` row its admission read and no longer runs `_UPDATES_SQL`. It writes `replaces` on the first `attempting` row and calls the update action named by that row of `updates`, with `replaces` in the request: the replaced effect's action, ID and `confirmed` result from `effect_state`. The endpoint builds the update action's args from the version's args and that result. `Effects._recover_one` and the sweep read `replaces` from the effect's first `attempting` row, with the update action from `update_actions`, so a retry after a restart calls what the first attempt called. `_confirm` writes the `compensated` row of `replaces` as today. New view `update_admitted(replaces, effect_id)`: the outbox rows with `replaces` not NULL whose effect's `effect_state` is `attempting` or `unknown`. `claims` and `key_holders` in `views/03_current.sql` leave out an effect that `updates` or `update_admitted` names as replaced. On ddir, `admit_grants` carries the row of `updates` for the effect at the epoch of the grant, `granted` keeps it, and the output `admitted` is effect -> (action, key, replaced effect or 0, update action or 0). `Effects.handle` in `ddir/runtime.py` takes both from the `admitted` row and no longer reads the `updates` mirror, and sends the replaced effect's `confirmed_result` with the request. `Store.record_outbox` in `ddir/store.py` feeds a new input `replacements : ((effect), (replaced effect))` with the first `attempting` row, and `being_updated` is `updates` plus the `replacements` rows whose effect has outbox state 2 or 5.
  7. *An effect is taken back once (UU, UA, U5).* `updates` in `views/03_current.sql` gets one more condition on the replaced effect `s`: no effect with `compensates = s.effect_id` has an `effect_state` of `admitted`, `attempting` or `unknown`. The `undo:` arm of `cases` in `views/02_cases.sql` gets one more condition on the orphan `o`: no row of `update_admitted` with `replaces = o.effect_id`. `admissible` in `views/05_gate.sql` leaves out a candidate whose `compensates` is in `update_admitted`, which covers the undo a case asks for. The lock of the target's key makes the two admissions one step each against the other. On ddir, `replaceable` leaves out an orphan whose compensating effect (`effect_compensates`) is in `granted` or has outbox state 2 or 5, `undo_unreplaced` leaves out an orphan that a `replacements` row whose effect has outbox state 2 or 5, or a grant in `granted`, names, and `eligible` leaves out a compensating effect whose target such a row or grant names.
  8. *Ended is recorded at the admission that passes it (E5, ES, DD34).* Today's `ended_effects` is renamed `ended_now`. `ended_recorded` is `SELECT DISTINCT jsonb_array_elements_text(ended) AS effect_id FROM outbox WHERE ended IS NOT NULL`. `ended_effects` is the union of the two, so `claims`, `key_holders`, `versions`, `retired_runs` and `rt/sql/maintenance.sql` read it unchanged. `execute` writes the `ended_now` rows its admission read as the `ended` array of the first `attempting` row, or NULL when there were none. Nothing else writes the column, and no sweep is needed: an effect that ended and that no admission passed holds its key again when its case declares it again, which no property forbids. Maintenance moves a row with `ended` to `archive_outbox` only with the outbox rows of every effect it names. On ddir, `admit_grants` is joined on (action, key) to `ended_effects` at the epoch of the grant, a variable keeps the pairs until the `attempting` row lands, and a new output `admitted_ended : ((effect, ended effect), ())` gives them to `Effects.handle`. `Store.record_outbox` feeds a new input `ended_marks : ((ended effect), ())` with the first `attempting` row. `claims` subtracts `ended_marks` as it subtracts `ended_effects`, and `never_again` adds it.
  9. *Tests each engine needs.* The traces of `Mut_CA`, `Mut_CV`, `Mut_CS`, `Mut_CD`, `Mut_KP`, `Mut_KL`, `Mut_ES`, `Mut_ESC`, `Mut_UU` and `Mut_UA` in `formal/spec/out/` are the scenarios: each is a sequence of input changes, records, acceptances and gate steps that the engine as written gets wrong.

## 10. What is checked

### TLA+: `formal/spec/Model.tla`

Two cases, a root P and a child C that P declares. Bodies are functions of their snapshot and are set per config: which effects each declares for each input value and which of them it commits, on which input P declares C, which effect a body awaits, whether a failed awaited effect is reissued, whether a case returns `ctx.end` or stays live, and whether P has a step. A config also names the cases that may depart or be stopped, the maintained effects with a commit time, and the key whose action declares `update=`. Effects `f`, `e` and `r` share one key and `e2` has its own. `r` is the next issue of `e`, and three things declare it. A body set to reissue declares `r` when it sees `e` failed. An await that sees `e` unknown reads the operator's decision: with none the run is pending, on `reissue` the call declares `r` and awaits its outcome in turn, on `done` the body goes on, on `abandon` it takes its failure path. A case set to `on_unknown="raise"` fails its run on an unknown effect and reads no decision. And a maintained declaration of `e` reads the issue key of `e` for its case: once the engine compensated `e`, by an undo the case did not declare or by an update, the run declares `r` in place of `e` and awaits `r` where it awaited `e`. A committed declaration reads no issue key. The undo of an effect is an effect of the spec, on a key of its own, and takes the gate's two steps. A case set as a saga calls `ctx.undo()` on its failure path, and as its whole body on a chosen input value: it reads what the case has in flight and is pending while that is not empty, then reads `undoable:`, declares the undo of the newest entry and awaits its outcome. With `UseTimer` the spec has a clock, `now`, that the environment moves up to a bound and that is not fair. P declares a set of effects before its timer, then awaits the timer on the input values a config names, and the rest of its body runs once the timer fired. A config may give C a timer of its own, make P's wait a race with a second input `w` that stands for a `race:` key, have P read a second timer with `fired` and skip the wait once it fired, or have the body read the timer with `fired` and return. A run records its `read_at` and the deadline of its timer read, and the timer key is present exactly when the latest run of the case read it and the clock reached that run's deadline, as the engines serve it.

The spec covers, in one transition system: input changes. Invocations that snapshot and record later. Revalidation and rollback, through inputs, outcomes and the step seal. Acceptance of done runs and of timed waits, the case seal and a step seal through one Settler handler per case. Timers whose deadlines move with the data and a clock that passes them at any step. Ownership with withdraw and hold across parent and child. The gate with its two steps, keys, conflicts and an operator's resolution. Attempts with refusals, lost responses, retries and the window, for effects and undos alike. The answer `unknown`. The reissue of a failed effect. An operator's decision on an unknown effect, with its three choices, the run that waits for it and the reissue the call awaits. An operator's resolution that opens the key of a failed effect. The next issue of a compensated effect. Commits, at admission, by conversion and by commit time, and the effects they keep. Departures and stops. Keys freed by ended effects. Updates in place. Undo with its wait, its order and its retries, for an orphan and for a target its owners ask to undo, and the wait of `ctx.undo()` for effects in flight and for a decision. Maintenance as a deletion. Crash and restart.

**What the TLA+ spec abstracts.**

- One statement is one step. A read followed by a write that depends on nothing else is one step where a change between the two has the same effect as a change after the write: the read of `admissible` with its `attempting` row, the window check with its row, and the request with the row that records its answer. A crash between a request and its row is the "lost" outcome.
- Three writes for one effect each read that the other two are absent: the first `attempting` row of its undo, the first `attempting` row of an update that replaces it, and its row of `commitments`. Each is one step of the spec. They are steps of different handlers in the engine, which takes the lock of the effect's business key for all three (section 9).
- The table `accepted` is two variables: `base`, the newest case-scope row per case, and `sseal`, the one row of step S. Acceptances of a case are written in version order (X2), and no relation reads an older one.
- The table `declared` is one set of pairs. The child row is the pair of C and P.
- The outbox is the state per effect with the attempt count. Insert-only history is not kept. `dirty` is kept as a variable.
- The gate's one-handler rule (K5.5) is built into the steps. The spec does not model a second task that acts on a stale row.
- The window check and the request of a re-send are one step, which is H5 with its slack.
- A target may refuse any request, also one for an effect it already wrote (H5, DD20).
- The undo case is not a case of the spec. Its one effect is, and `undo_admissible` stands in for "the undo case exists and stands".
- The operator's decision on `e` is one input key. It is set once, to one of the three choices, after `e` is `unknown`, and never taken back (H9). The result an operator records with `done` is not modelled. No other effect has a decision: a run that waits for one waits for good.
- `e` has one next issue, `r`, and `r` has none. In a config without `r`, and for `f` and `e2` in every config, a declaration of a compensated effect names that effect, which is inert. The behaviors of such a config are those of a next issue that is never admitted, less the conflict an idle next issue would raise. `Await`, `Reissue`, `Full`, `SagaDecide`, `Recall`, `RecallAwait`, `Timed`, `Update` and `UpdateTimed` have `r`.
- The issue key is one value per run, for `e`. What `ctx.undo()` found in flight is one set per run.
- A body that reissues a failed `e`, or an undone `e` by its `EffectUndoneError`, does not await `r`. An await that reissues an unknown `e` on the decision does, as the SDK call does.
- Which effects a case commits is a set per case, `CommitP` and `CommitC`. A conversion is a case that commits an effect another case maintained. A commit time that passes, and the end of a stay's grace, are steps of the environment. A row that returns after its grace is a new case, which the spec does not have: a stopped case never returns.
- The update action of a key is the effect that replaces, and the replaced effect is recorded with that effect's admission. An update's `confirmed` row compensates the replaced effect in the same step.
- The table `ended` is one set of effects, written by the step that writes an `attempting` row for an idle effect.
- The answer `unknown` with an attempt left and a lost response are one transition. They differ with no attempt left, where the answer ends the effect. The answer shares the bound of the lost responses.
- `undoable:` is a sequence the run records whole. The undo a saga declares is the undo effect of the spec, the one `undo_admissible` admits for an orphan. A saga declares one undo per run. A body that passes `compensates=` without `ctx.undo()` is not modelled.
- The refusals of the undos are bounded per config, as lost responses are. The refusals of the other effects are bounded by `max_attempts` alone.
- The clock is read by timers only: no settle window, budgets or `first` policy. No pauses and checks. Each only removes admissions. A body's `ctx.now` is not modelled. A config has one timer per case and one deadline per input value, and a timer read is one per run.
- Not modelled: loops and checkpoints, nested scopes, effects declared in a sealed scope, voiding, retained children, approvals and tool calls (an answer is an input change), revisit handlers, a child's result read by its parent, more than one child, depth above one. A parent that awaits its child is stood in for by a parent that stays pending on an effect of its own (`SagaPend`).

- One commit obligation, "o", shared by the effects in `Obl`. An effect is recorded for it when `commitments` records it, which no config with `Obl` does by a commit time. A row that returns after its grace is stood in for by a case that exists again or by another case that commits another effect of the obligation: a second stay of one row and a case of a `"key"` obligation differ only in their scope, which the obligation abstracts. Only a plain commit (issue 0) reads the obligation key.
- A peek is of one input, q, by P, whose declarations depend on it. `FollowsPeek` is checked only in `Peek_Lag`, where it must be violated.
- A list `retryable=` is not modelled: it decides which answer an exception is, and the spec has the answers.

**Fairness.** Weak fairness of each loop: the Invoker's read and its record per case, the Settler per case, the gate per effect and per undo, and the restart. Input changes, window expiry, crashes, lost responses, `unknown` answers, operator resolutions, the operator's decision and maintenance are not fair. They stop at their bounds.

**Results.**

A scenario sets the two bodies. Every config runs the one spec with every rule on.

| Config | Scenario |
|---|---|
| `Tree` | P declares `f` when x is 0 and the child C when x is 1. C declares `e`, on the key of `f`, when z is 0. P stays open, C ends. It exercises conflict, withdrawal, undo, a failed effect that keeps its key, and a child dropped and declared again. |
| `Await` | C declares `e` and awaits its outcome. A failed `e` is reissued as `r`. On an unknown `e` the await waits for the operator's decision, and reissues `e` as `r` and awaits `r`, goes on, or fails by it. A C that its parent dropped and declared again declares `r` in place of a compensated `e`. It exercises pending and failed runs, outcome keys, the three ways to the next issue and the three choices. |
| `Order` | C declares `e` and `e2`, on two keys. Both cases stay open. It exercises the undo order and acceptances that are not seals. |
| `Step` | P has step S and declares `f`. P ends. It exercises the step seal, the case seal and acceptance. |
| `Pend` | P declares `f` and C together and awaits `f` with `on_unknown="raise"`. C declares `e2`. It exercises a child settled by a pending parent. |
| `Operator` | `Tree` where an operator may resolve the conflict and an undo may be refused until it fails. |
| `Reissue` | C declares `e`, awaits it and reissues it. P declares `f`, another version of the key, once x is 1. An operator may decide on the unknown effect and may resolve the conflict. It exercises a key yielded to the reissue alone. |
| `Saga` | C is a saga. With z at 0 it declares `e2` and `e` and awaits `e`, and calls `ctx.undo()` when `e` fails. With z at 1 its whole body is `ctx.undo()`. P declares `e2` as well once x is 1. It exercises an undo its owners ask for, an effect two cases own, the wait for an effect in flight, and one undo effect admitted for an owned target and for an orphan. No crash and no lost response. |
| `SagaRoot` | P is the saga: it declares `e2`, and with x at 1 its whole body is `ctx.undo()`. C declares `e2` as well while z is 0. It exercises the wait for another asker that is undecided. |
| `SagaPend` | The saga C of `Saga` under a parent that stays pending: P awaits `f`, on the key of `e`, and an operator resolves the conflict for `e`. It exercises a saga that ends while its parent is pending. |
| `SagaCrash` | `Saga` with a crash, a lost response and an `unknown` answer. |
| `SagaLive` | `Saga` with a crash, a lost response, an `unknown` answer and a refused undo, with one input change and four runs. It is small enough for the liveness properties. |
| `SagaDecide` | C is a saga that declares `e` and `e2` and awaits `e2`. When `e2` fails it calls `ctx.undo()`, which undoes a confirmed `e` and waits for the operator's decision on an unknown `e`. It exercises the wait for a decision, and a case that keeps the issue it undid itself. |
| `Recall` | Recall, release, recall again. P declares `e` while x is 0, does not await it, and stays open. It exercises the next issue of a compensated effect, the three flaps of DD30, and a next issue that is undone in its turn. |
| `RecallAwait` | `Recall` with a body that awaits `e` and reissues it when it fails, and an operator who may decide. |
| `Stop` | `Tree` where either case may depart or be stopped. It exercises the undo of what a stopped case maintained, and a finished case that a stop leaves as it is. |
| `Commit` | P maintains `e2` and commits `f` once x is 1, and stays live. C, declared while x is 0, maintains `f` while z is 0. P may be stopped. It exercises a commit at admission, a conversion of the effect C maintained, a conversion while its undo is in flight, and a stop that keeps what was committed. |
| `Timed` | `Recall` with a commit time on `e`. It exercises a commit time against a withdrawal and an undo in flight. |
| `EndKey` | C commits `e` and ends. P, live, commits `f` on the key of `e` once x is 1. It exercises a key freed by an ended case's effect. |
| `Update` | P maintains `e` while x is 0 and `f`, on the same key, while x is 1. The key's action declares `update=`. `r` is the next issue of `e`. It exercises an update in place, a case that declares the replaced effect again during the update, and the redo of an updated effect. |
| `UpdateTimed` | `Update` with a commit time on `e`. It exercises a committed effect that ends when P drops it, another version that takes the key, and P declaring the committed effect again. |
| `Respawn` | C commits `e` and stays live. P declares C while x is 0 and maintains `f`, on the key of `e`, while x is 1. It exercises an ended effect whose case stops existing and exists again. |
| `UpdateChild` | Two cases on one `update=` key: C maintains `e` while z is 0, and P maintains `f` while x is 1. It exercises an update of another case's orphan, an update that waits for an undo in flight, and an undo that waits for an admitted update. |
| `UpdateCrash` | `UpdateChild` with a crash, a lost response and an `unknown` answer. |
| `Parent` | P declares `f` and C, and ends. C maintains `e2` while z is 0, stays live and may be stopped. It exercises a finished parent that keeps what its child still declares, also after the child is stopped, and the undo of an effect the child withdraws. |
| `Deep` | `Tree` with more input changes, runs and crashes. |
| `Stale` | `Tree` where an invocation may start for a case that is not due. |
| `Full` | Every feature at once: the step, `f` and `e` on one key, `e2`, the child, the await and the reissue. |
| `DecideUnawaited` | `Await` where C does not await `e` and stays live. On an `unknown` `e` the declaration itself reads the operator's decision, and on `reissue` declares `r`. It exercises a decision followed by a body that never waits (DD28, L10). |
| `CommitReissue` | `Await` where C commits `e` and `r`, one obligation. It exercises a `failed` commit reissued by `reissue=` and an `unknown` commit reissued on the decision (E6), under G17 and L11. |
| `Return` | `Respawn` where P commits `f` once x is 1, and `f` and `e` are one obligation: the second stay commits with other args. It exercises a commit that reads its obligation and declares what an earlier stay committed (DD37). |
| `ReturnConvert` | `Return` where C maintains `e` and P commits `e` while x is 0: the first stay converts a maintained effect, the second commits `f`. It exercises an obligation recorded under the maintained effect's ID. |
| `ShareKey` | P commits `f` and C commits `e`, one obligation, both live, and an operator may resolve their conflict: scope `"key"`. It exercises two cases that read the obligation before either is recorded. |
| `DecideReturn` | C commits `e`, which may end `unknown`. An operator may choose `reissue`, C declares `r`, and the row returns: P commits `f` of the same obligation. It exercises the exception of an operator's reissue and a returning row after it. |
| `Sleep` | The deadline does not move. With x at 0 P maintains `e2`, waits, then maintains `e`. With x at 1 it maintains `e` and does not wait. `e`, declared by a done run, is withdrawn by a timed wait (DD38). |
| `SleepLater` | Dunning: P waits, then maintains `e`, with an undo and its next issue `r`. x moves the deadline later after it fired. `e` is undone, and `r` is admitted only once the clock reaches the new deadline. |
| `SleepEarlier` | x moves the deadline earlier, still ahead of the clock, and changes what P declares before the wait. |
| `SleepPast` | x moves the deadline behind the clock, which never moves: the run that reads the key absent is pending, is never accepted, is rolled back by its record, and nothing is withdrawn. Also run with `TP` off (`SleepPastNoTP`), which must hold. |
| `SleepFlight` | With x at 0 P maintains `e`. With x at 1 it waits, then maintains `e`. The clock may pass the deadline between the read and the record, the record and the recheck, and the recheck and the write. The last is accepted, and O5 holds the undo of what it withdrew until the re-run is decided. |
| `SleepTwo` | P reads a second timer with `fired` and maintains `e` once it fired, else waits on the first. The second fires before the first's deadline and `e` is sent again: allowed, since the snapshot differs outside the keys waited on. It shows O8 is not stated too strongly. |
| `SleepMixed` | P's wait is a race of its timer and `w`. It is never accepted while it waits on both, and `e` stays owned (O2). |
| `SleepChild` | P waits, then declares C and ends. x moves its deadline later after it fired, so a timed wait of P drops C (O3), and `e2` is undone once P is decided (O5). C waits, then maintains `e2`: a child accepted on a timed wait, kept by a finished parent (C2). |
| `Fired`, `FiredLater` | `Sleep` and `SleepLater` with a body that reads the timer with `fired` and returns. |
| `Peek` | `Tree` where P peeks the input q and declares `f` or nothing by it, and q may change. Runs are accepted and sealed whose peeked input has since changed (DD39). |
| `PeekStep` | `Step` with the peek of q inside step S: a run that reads the seal of S gets the value S peeked. |
| `PeekAwait` | `Peek` where P awaits the outcome of `f`, which it declares when it peeks 0, and q may change while it waits. A run that continues the waiting run holds its peek (DD41). Checks all 58 and `PeekHoldsOnContinue`. |
| `PeekStepAwait` | `Step` with the peek of q inside S, and P awaits `f` after S. x, y and q may change while it waits: the peek in S holds while y does not move. Checks all 58 and `PeekHoldsOnContinue`. |

"All 58" is the 43 invariants and 5 action properties of section 5 (safety) and the 10 liveness properties, checked in one TLC run. "Safety 48" leaves the liveness properties out. Bounds: input changes over the named keys, runs per case, crashes, `max_attempts`, lost responses and `unknown` answers together, clean refusals of undos, operator resolutions, operator decisions. An operator who may decide may choose any of `reissue`, `done` and `abandon`.

| Config | Input changes | Runs | Crashes | Attempts | Lost or `unknown` | Undo refusals | Resolutions | Decisions | Properties | Result | States | Depth | Time |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `Tree` | 2 over x, z | 3 | 1 | 2 | 1 | 1 | 0 | 0 | all 58 | holds | 172,853 | 38 | 191s |
| `Await` | 2 over x, z | 3 | 1 | 2 | 1 | 0 | 0 | 1 | all 58 | holds | 429,295 | 40 | 1289s |
| `Order` | 2 over x, z | 3 | 1 | 2 | 0 | 1 | 0 | 0 | all 58 | holds | 335,680 | 36 | 433s |
| `Step` | 3 over x, y | 3 | 1 | 2 | 1 | 0 | 0 | 0 | all 58 | holds | 303,242 | 27 | 141s |
| `Pend` | 2 over x, z | 3 | 1 | 2 | 1 | 0 | 0 | 0 | all 58 | holds | 657,801 | 35 | 944s |
| `Operator` | 2 over x, z | 3 | 0 | 2 | 1 | 2 | 1 | 0 | all 58 | holds | 180,961 | 38 | 218s |
| `Reissue` | 1 over x | 3 | 1 | 2 | 1 | 1 | 1 | 1 | all 58 | holds | 219,390 | 32 | 1071s |
| `Saga` | 2 over x, z | 3 | 0 | 2 | 0 | 1 | 0 | 0 | all 58 | holds | 185,787 | 35 | 495s |
| `SagaPend` | 0 | 3 | 0 | 2 | 0 | 0 | 1 | 0 | all 58 | holds | 1,584 | 26 | 8s |
| `SagaRoot` | 3 over x, z | 3 | 0 | 2 | 0 | 1 | 0 | 0 | all 58 | holds | 131,201 | 34 | 326s |
| `SagaDecide` | 1 over z | 3 | 1 | 2 | 1 | 0 | 0 | 1 | all 58 | holds | 403,668 | 35 | 1892s |
| `SagaLive` | 1 over x, z | 4 | 1 | 2 | 1 | 1 | 0 | 0 | all 58 | holds | 564,308 | 38 | 1361s |
| `Recall` | 3 over x | 4 | 1 | 2 | 1 | 0 | 0 | 0 | all 58 | holds | 74,654 | 36 | 52s |
| `RecallAwait` | 2 over x | 4 | 1 | 2 | 1 | 0 | 0 | 1 | all 58 | holds | 96,062 | 33 | 295s |
| `Stop` | 2 over x, z | 3 | 0 | 2 | 0 | 0 | 0 | 0 | all 58 | holds | 64,054 | 33 | 52s |
| `Commit` | 3 over x, z | 3 | 0 | 2 | 0 | 0 | 0 | 0 | all 58 | holds | 1,723,286 | 37 | 1508s |
| `Timed` | 3 over x | 4 | 1 | 2 | 1 | 0 | 0 | 0 | all 58 | holds | 97,932 | 36 | 62s |
| `EndKey` | 1 over x | 3 | 1 | 2 | 1 | 0 | 0 | 0 | all 58 | holds | 10,429 | 25 | 11s |
| `Update` | 3 over x | 4 | 1 | 2 | 1 | 0 | 0 | 0 | all 58 | holds | 150,459 | 36 | 151s |
| `UpdateTimed` | 3 over x | 4 | 1 | 2 | 1 | 0 | 0 | 0 | all 58 | holds | 247,884 | 37 | 221s |
| `Respawn` | 2 over x | 3 | 1 | 2 | 1 | 0 | 0 | 0 | all 58 | holds | 74,578 | 34 | 84s |
| `UpdateChild` | 3 over x, z | 3 | 0 | 2 | 0 | 0 | 0 | 0 | all 58 | holds | 73,164 | 35 | 118s |
| `Parent` | 2 over z | 3 | 1 | 2 | 1 | 0 | 0 | 0 | all 58 | holds | 1,008,888 | 35 | 1122s |
| `SagaCrash` | 2 over x, z | 3 | 1 | 2 | 1 | 1 | 0 | 0 | safety 48 | holds | 2,546,044 | 39 | 1230s |
| `Deep` | 3 over x, z | 4 | 2 | 2 | 1 | 0 | 0 | 0 | safety 48 | holds | 2,350,260 | 46 | 907s |
| `UpdateCrash` | 3 over x, z | 3 | 1 | 2 | 1 | 0 | 0 | 0 | safety 48 | holds | 761,548 | 40 | 339s |
| `Stale` | 2 over x, z | 3 | 0 | 2 | 0 | 0 | 0 | 0 | safety 48 | holds | 773,580 | 37 | 421s |
| `Full` | 2 over x, y, z | 3 | 0 | 1 | 0 | 0 | 0 | 0 | safety 48 | holds | 195,279 | 36 | 275s |
| `DecideUnawaited` | 2 over x, z | 3 | 1 | 2 | 1 | 0 | 0 | 1 | all 58 and L10 | holds | 302,460 | 37 | 496s |
| `CommitReissue` | 2 over x, z | 3 | 1 | 2 | 1 | 0 | 0 | 1 | all 58 and L10 | holds | 411,404 | 35 | 1411s |
| `Return` | 2 over x | 3 | 1 | 2 | 1 | 0 | 0 | 0 | all 58 | holds | 157,236 | 30 | 379s |
| `ReturnConvert` | 2 over x | 3 | 1 | 2 | 1 | 0 | 0 | 0 | all 58 | holds | 130,288 | 27 | 263s |
| `ShareKey` | 1 over x, z | 3 | 1 | 2 | 1 | 0 | 1 | 0 | all 58 | holds | 664,276 | 27 | 2690s |
| `DecideReturn` | 2 over x | 3 | 0 | 2 | 1 | 0 | 0 | 1 | all 58 and L10 | holds | 264,456 | 32 | 1002s |
| `Sleep` | 2 over x | 4 | 0 | 2 | 0 | 0 | 0 | 0 | all 58 | holds | 367,414 | 36 | 669s |
| `SleepLater` | 1 over x | 5 | 1 | 2 | 1 | 0 | 0 | 0 | all 58 | holds | 261,043 | 39 | 421s |
| `SleepEarlier` | 1 over x | 4 | 0 | 2 | 0 | 0 | 0 | 0 | all 58 | holds | 108,288 | 29 | 183s |
| `SleepPast` | 1 over x | 3 | 1 | 2 | 1 | 0 | 0 | 0 | all 58 | holds | 49,764 | 30 | 85s |
| `SleepPastNoTP` | 1 over x | 3 | 1 | 2 | 1 | 0 | 0 | 0 | all 58 | holds | 49,764 | 30 | 88s |
| `SleepFlight` | 1 over x | 3 | 1 | 2 | 1 | 0 | 0 | 0 | all 58 | holds | 15,641 | 26 | 17s |
| `SleepTwo` | 2 over x | 4 | 1 | 2 | 1 | 0 | 0 | 0 | all 58 | holds | 548,836 | 37 | 959s |
| `SleepMixed` | 2 over x, w | 4 | 1 | 2 | 1 | 0 | 0 | 0 | all 58 | holds | 102,715 | 24 | 100s |
| `SleepChild` | 1 over x | 4 | 0 | 2 | 0 | 0 | 0 | 0 | all 58 | holds | 764,193 | 34 | 2159s |
| `Fired` | 2 over x | 4 | 0 | 2 | 0 | 0 | 0 | 0 | all 58 | holds | 196,558 | 34 | 331s |
| `FiredLater` | 1 over x | 5 | 1 | 2 | 1 | 0 | 0 | 0 | all 58 | holds | 152,629 | 37 | 172s |
| `Peek` | 2 over x, z, q | 3 | 1 | 2 | 1 | 1 | 0 | 0 | all 58 | holds | 51,502 | 31 | 93s |
| `PeekStep` | 3 over x, y, q | 3 | 1 | 2 | 1 | 0 | 0 | 0 | all 58 | holds | 469,086 | 27 | 266s |
| `PeekAwait` | 2 over x, z, q | 3 | 1 | 2 | 1 | 0 | 0 | 0 | all 58, `PeekHoldsOnContinue` | holds | 38,244 | 32 | 76s |
| `PeekStepAwait` | 2 over x, y, q | 3 | 1 | 2 | 1 | 0 | 0 | 0 | all 58, `PeekHoldsOnContinue` | holds | 48,497 | 26 | 34s |

The clock of the timer configs stops at 2 in `Sleep`, `SleepLater`, `SleepTwo`, `Fired` and `FiredLater`, at 3 in `SleepEarlier` and `SleepChild`, at 1 in `SleepFlight` and `SleepMixed`, and at 0 in `SleepPast`. `Sleep`, `Fired`, `SleepEarlier` and `SleepChild` have no crash and no lost response, so that their liveness check stays small. `SleepLater`, `SleepPast`, `SleepFlight`, `SleepTwo` and `SleepMixed` have both.

Bounds that are smaller in some configs:

- `Order` has no lost response. Lost responses of undos are covered by `Tree`, `Step` and `Pend`.
- Undo refusals are allowed in `Tree`, `Order`, `Operator`, `Reissue`, `Saga`, `SagaRoot`, `SagaCrash` and `SagaLive` only. In the other configs an undo still takes every gate step, and is uncertain after a crash or a lost response.
- `Full` and `Stale` have no crash and no lost response. The environment of `Full` only changes inputs, and crashes, lost responses, refusals, resolutions and reissue decisions are covered by the scenario configs.
- The liveness properties are not checked on `Deep`, `Stale`, `Full`, `SagaCrash` and `UpdateCrash`.
- `Saga`, `SagaRoot` and `SagaPend` have no crash and no lost response, so that their liveness check stays small. `SagaCrash` checks the safety properties of `Saga` with both, and `SagaLive` and `SagaDecide` check every property, the saga's liveness included, with a crash and a lost response.
- `Stop`, `Commit` and `UpdateChild` have no crash and no lost response, for the same reason. `UpdateCrash` checks the safety properties of `UpdateChild` with both. A commit at admission, a commit time and an ended effect are checked with a crash and a lost response by `EndKey`, `Timed`, `UpdateTimed` and `Respawn`. A conversion and a stop are not.
- `Recall`, `RecallAwait`, `Timed`, `Update`, `UpdateTimed` and `SagaLive` allow 4 runs, because their scenarios need them: declare, release, declare again and read the outcome, and for the saga wait, undo and return.

TLC 2.19, on 16 cores. Every config ran four at a time with 4 workers and a heap of up to 8 GB each, the largest first. The longest, `Commit`, took 1,508 seconds with its liveness check, and the longest without liveness, `SagaCrash`, 1,231 seconds. The longest mutation, `Mut_CV`, took 543 seconds, and every other mutation under a minute. The witnesses ran eight at a time with 2 workers each. The states at which a mutation is found vary with the number of workers.

Properties restated for DD26 to DD28, and why none is weaker. In a config with no saga no case names an undo, so no case asks for one.

| # | Restatement | Why it is not weaker |
|---|---|---|
| O5 | A case whose newest run names the undo, is current and did not fail, in a settled case, is left out of the askers, with a parent counted only through such cases | With no saga the set left out is empty and the formula is the one before. With a saga, every case that does not ask for the undo is held to `decided` as before, and O6 holds the cases that ask to K4 |
| U1 | The clause for orphans applies to a target no case owns. A target a case owns gets the clause over what the asking cases own | Under the rule before, no undo got an `attempting` row for an owned target, so every attempt it allowed falls under the unchanged clause. O6 covers what the clause for orphans said about an owned target: the row needs every owner to ask |
| G8 | "Did not see as clean" includes an `unknown` answer | The TLA+ formula is unchanged: `unknown` implies dirty. The Lean theorem `unknown_needs_dirty` gains the case of an `unknown` answer, and `refusal_unknown_needs_dirty` is the statement before, for the answers that existed |
| G13 | "An operator chose the reissue" reads "the decision is `reissue`" | The decision has three values where it had one. A request on `done`, on `abandon` or on none violates the property |
| G6, G9, G12 | Checked with the answer `unknown` in the environment | Stronger environment |

The run that waits for a decision is pending where the spec before made it fail. A pending run lets its case stand, so more admissions are reachable, and every property holds over them.

Properties restated for DD24 and DD28 to DD31, and why none is weaker than the decision it follows.

| # | Restatement | Why it is not weaker |
|---|---|---|
| G15 | A request may start while another effect of the key is `failed` when an operator's resolution of the key names the effect | This is the one property that allows more, and it allows exactly the decision of DD24: every request it allowed before it allows, and the new one needs a stored row of an operator that names the version. G4 and G5 have their formulas unchanged and hold in every config with a resolution (`Operator`, `Reissue`). The exemption does not reach an `unknown` effect: G13 is checked in `Reissue` with resolutions, and `Mut_FRU` fails it |
| G13 | Adds "or on a conflict resolution" to what starts no request | Stronger text, the same formula |
| L5 | Entitled also when the key is held by a `failed` effect and a resolution names the effect | More states are entitled. Stronger |
| U1 | The formula is unchanged. The gate has no order conjunct for an asked undo | Same formula, checked at every `attempting` row of an undo. "A case asking for the undo" is read from the base facts, and those include the read of what is in flight |
| O5, O6 | "Is current" for a run that called `ctx.undo()` includes its read of what is in flight | Fewer runs count as asking, so O6 asks more of an `attempting` row. Stronger |
| L7 | The formula is unchanged: it still names the undo order in its premise | Same formula. The premise names more than the gate reads, so the property is the one before |
| G6, G8, G14 | The Lean theorems are joined by `unlisted_is_unknown`, `refusal_is_promised` and `listed_retryable_counts` | The answer table and its theorems are unchanged. The new theorems say which row a listed type enters by |
| S, O, G | Checked with a body that waits for a decision by default, awaits the reissue the decision declares, and declares the next issue of a compensated effect | More runs are pending and more effects are declared. Every property holds over them. `Pend` keeps a body with `on_unknown="raise"` |

Properties restated for maintain, commit and end, and why none is weaker than the rule it follows.

| # | Restatement | Why it is not weaker |
|---|---|---|
| U4 | `IssueAfterUndo` asks that the run maintains the effect. No action opts out of redo, so no formula reads a request for a withheld issue | A conjunct is added. A commit has no next issue, so the formula it replaces had nothing to say of it. It also allows the next issue on a run that read the effect `unknown` and the decision `reissue`, maintained or committed (DD28): that is the one reissue H9 allows, and G13 still checks it was chosen |
| L9 | The premise names a maintained effect | Every effect but a commit is maintained, and a commit is never compensated (C1) |
| G4, G5 | Leave out an effect that has ended and an orphan an update replaces | These are the effects E5 and E7 free from the lock. Each is `confirmed` or `failed`, so neither is sent again (G12). An effect that has ended and whose key another effect then took is recorded and stays left out (ES). No committed effect is left out for being committed: one that a live unfinished case owns and that no admission passed counts, so two cases committing one key at once are still held to one holder |
| U5 | Reads "an effect an admitted update replaces" and "an undo in flight or `unknown`" | The formula is unchanged. It is checked with two cases on one key, where it failed for the rules before (`Mut_UU`, `Mut_UA`). The preference for the update is U6 |
| C1 | A conversion needs a run that stands (C3) | Fewer commitments are recorded, and each one recorded is still never compensated |
| M1 | The relations compared include `kept_by_parent` and the two enabling conditions of a commitment | More relations. Stronger |
| C2 | Speaks of the effects the child's latest accepted run declares, where it spoke of every effect a run of the child declared | This is the one property that forbids less, and it forbids exactly what E4 keeps: an effect the child withdrew is an orphan by O2, and L6 asks that it is undone. A stop of the child is in the environment of `Parent`, and the property holds over it |
| L6 | The premise reads the keep from the base facts, not from the rule's switch | The same formula with every rule on. With KL off it still asks for the undo of a withdrawn effect |
| O3 | Holds while no case is stopped | A stopped child, or the child of a stopped parent, is gone by a fact, not by a run. O2 covers what such a child declared: it is undone as an orphan only through K6 |
| U2 | Counts a confirmed update as what compensates its target | The target is still `confirmed` and written. U5 adds that it is taken back once |
| U3 | Leaves out committed effects | `undoable:` never lists them (CU), and C1 states that nothing undoes them |
| L5 | An ended effect, and an orphan an update replaces, free the key | More states are entitled. Stronger |
| S, O, G, L | Checked on ten more configs, with stops, commits, commit times, ended keys and updates | More states. Every property holds over them |

`Mut_E5` is retired. It switched off the order conjunct of `asked_undo`, and the gate has no such conjunct (DD26, DD29). With the wait of `ctx.undo()` in place the conjunct could not be shown to be needed: a run that asks stops standing the moment an effect of its case is in flight, so the mutation violated nothing. The order of an asked undo is checked by U1 as before, and `Mut_E7`, which removes the wait, fails U3. The witness `W_AskedOrderWaits` is restated: an asked undo waits because an effect of its case went in flight after the run that asked had read what was in flight.

Mutations. Each switches one rule off (`Off`) on the scenario where it matters. Each must be violated.

| Config | Rule off | Scenario | Property violated | States when found | Depth |
|---|---|---|---|---|---|
| `Mut_A1` | the latest run of a finished case is its sealed run | one case, 3 changes of x | `CaseSealOwns` | 412 | 10 |
| `Mut_A2` | a run is accepted by a recheck, never at its record | `Tree` | `WithdrawalDecided` | 383 | 10 |
| `Mut_A2V` | acceptance is a stored row, not a view over `rollback` (DD1) | `Order` | `WithdrawalDecided` | 1,037 | 11 |
| `Mut_A4` | a finished case exists and is settled whatever its parent declares (DD16) | `Tree` | `SealedRunIsLive` | 960 | 11 |
| `Mut_B1` | the absent seal read stays live | one case with step S, 3 changes of y | `StepSealRespected` | 267 | 11 |
| `Mut_B2` | one Settler handler per case | the same | `StepSealRespected` | 817 | 12 |
| `Mut_C1` | the undo wait | `Tree` | `NoUndoWhileUndecided` | 6,916 | 14 |
| `Mut_C2` | the undo order reads the stored table `declared` | `Order` | `UndoNewestFirst` | 165,809 | 20 |
| `Mut_C2m` | a row of `declared` outlives the run that wrote it (DD21) | `Order` | `MaintenanceInvisible` | 39,070 | 15 |
| `Mut_C3` | the undo wait covers the parents of a declarer (DD4) | `Order` | `NoUndoWhileUndecided` | 25,400 | 17 |
| `Mut_C3V` | the parents of a declarer are read from `declared`, not from the kept runs (DD21) | `Order` | `NoUndoWhileUndecided` | 92,820 | 18 |
| `Mut_D1` | a conflict counts what every case wants, valid or not | `Tree` | `NoContestedCommit` | 1,060 | 11 |
| `Mut_D2` | a case whose latest run names nothing for a key wants what it holds (DD5) | `Tree` | `NoContestedCommit` | 1,056 | 11 |
| `Mut_H` | only an effect a standing run names is admissible | `Tree` | `NoHeldAdmission` | 9 | 4 |
| `Mut_K4` | an effect is admitted only for a case that stands, not for one that is only settled | `Tree` | `NoHeldAdmission` | 69 | 7 |
| `Mut_L1` | an admission needs `stands`, not `decided` (DD3) | `Await`, no input change | `EntitledIsAdmitted`, a liveness property | 11 |  |
| `Mut_L2` | an undo needs every asker decided, not only standing (DD3) | `Pend` | `NoUndoWhileUndecided` | 18,101 | 15 |
| `Mut_L3` | an undo needs every asker decided, not only with its latest run accepted (DD3) | `Tree` | `NoUndoWhileUndecided` | 4,702 | 13 |
| `Mut_M2` | maintenance keeps the run a scope acceptance names (DD23) | `Step` | `SealFinal` | 5,681 | 11 |
| `Mut_K` | the key is a lock | `Tree` | `KeyExclusive` | 2,001 | 12 |
| `Mut_FK` | a failed effect keeps its key against every effect but its reissue (DD24) | `Tree` | `FailedKeepsKey` | 3,173 | 12 |
| `Mut_F1` | a failed effect yields its key to its reissue | `Await`, no input change | `EntitledIsAdmitted`, a liveness property | 92 |  |
| `Mut_F2` | a request after a clean refusal needs `admissible` | `Tree` | `NoStaleRetry` | 381 | 10 |
| `Mut_F3` | the attempt count is not read before an uncertain effect is sent again | `Tree`, `max_attempts` 1 | `IdemFinalWasSent` | 1,628 | 11 |
| `Mut_F6` | the durable `retryable` row | `Tree` | `UnknownIsHonest` | 187 | 8 |
| `Mut_F8` | an unknown effect yields its key to its reissue (DD13) | `Await`, no input change | `EntitledIsAdmitted`, a liveness property | 1,262 |  |
| `Mut_F9` | only an idle effect is admissible (DD6) | `Await`, no input change, one resolution | `GivenUpIsDead` | 138 | 12 |
| `Mut_F10` | a key is yielded to the reissue alone (DD13) | `Reissue` | `UnknownReissueIsChosen` | 17,018 | 19 |
| `Mut_U` | a refusal after an uncertain attempt ends `unknown`, not `failed` (DD20) | `Tree` | `OutcomeTruth` | 1,505 | 12 |
| `Mut_W` | an uncertain effect is sent again only inside its window (DD10) | `Tree` | `NonIdemAppliedOnce` | 338 | 9 |
| `Mut_UR` | a `retryable` refusal of an undo is retried (DD15) | `Tree` | `RetryableIsRetried` | 5,262 | 13 |
| `Mut_UF2` | a retry of an undo needs `admissible` (DD15) | `Tree` | `NoStaleRetry` | 10,991 | 15 |
| `Mut_UF3` | the count is not read before an uncertain undo is sent again (DD15) | `Tree`, `max_attempts` 1 | `IdemFinalWasSent` | 8,452 | 16 |
| `Mut_E0` | an undo that the owners of its target ask for is admissible (DD26) | `Saga`, no input change | `SagaEnds`, a liveness property | 800 |  |
| `Mut_E1` | the wait of an asked undo leaves out the cases that ask (DD26) | `Saga`, no input change | `SagaEnds`, a liveness property | 707 |  |
| `Mut_E2` | that wait counts a parent only through a child that does not ask (DD26) | `SagaPend` | `SagaEnds`, a liveness property | 1,127 |  |
| `Mut_E3` | every case that owns the target asks for the undo (DD26) | `Saga` | `NoUnaskedUndo` | 46,377 | 16 |
| `Mut_E4` | a case asks by the latest run it stands on, not by a held declaration (DD26) | `Saga` | `NoUnaskedUndo` | 14,423 | 13 |
| `Mut_E6` | every other asker of the target is decided (DD26) | `SagaRoot` | `NoUndoWhileUndecided` | 219,417 | 19 |
| `Mut_UK` | an `unknown` answer is not a refusal (DD27) | `Tree` | `AppliedIsRecorded` | 108 | 7 |
| `Mut_UC` | an `unknown` answer with no attempt left ends the effect `unknown` (DD27) | `Tree` | `UnknownIsCounted` | 379 | 9 |
| `Mut_H9` | a body declares the reissue of an unknown effect only on the decision `reissue` (DD28) | `Await`, no input change | `UnknownReissueIsChosen` | 466 | 14 |
| `Mut_DL` | a declaration of an unknown effect reads the operator's decision, awaited or not (DD28) | `DecideUnawaited` | `DecisionFollowed`, a liveness property | 51,693 |  |
| `Mut_UF6` | the durable `retryable` row of an undo (DD15) | `Tree` | `UnknownIsHonest` | 12,889 | 16 |
| `Mut_FR` | a failed effect yields its key to another version only on a resolution that names it (DD24) | `Tree`, one resolution | `FailedKeepsKey` | 7,095 | 13 |
| `Mut_FRU` | an unknown effect yields its key to no resolution (DD13) | `Reissue` | `UnknownReissueIsChosen` | 4,404 | 13 |
| `Mut_E7` | `ctx.undo()` waits while its case has an effect in flight (DD29) | `Saga` | `SagaLeavesNothing` | 2,175 | 13 |
| `Mut_E8` | `ctx.undo()` waits while an unknown effect its case owns has no decision (DD29) | `SagaDecide` | `SagaLeavesNothing` | 13,915 | 15 |
| `Mut_R0` | a declaration of a compensated effect declares its next issue (DD30) | `Recall`, 2 changes of x | `UndoneIsReissued`, a liveness property | 809 |  |
| `Mut_R1` | the next issue is declared only once the undo is confirmed (DD30) | `Recall`, 2 changes of x | `IssueAfterUndo` | 3,995 | 15 |
| `Mut_R2` | a case that declared the undo keeps the issue (DD30) | `SagaDecide` | `IssueAfterUndo` | 21,660 | 17 |
| `Mut_R3` | a failed or an unknown effect has no next issue without a reissue (DD30) | `Recall`, 2 changes of x | `IssueAfterUndo` | 242 | 10 |
| `Mut_CM` | a committed effect is never orphaned (E3) | `Commit` | `CommittedKept` | 1,063 | 10 |
| `Mut_CU` | `undoable:` leaves out committed effects (E3) | `Saga` where C commits `e2` | `CommittedKept` | 4,637 | 14 |
| `Mut_CA` | the admission of an effect a standing run commits records it in `commitments` (DD33) | `Commit` | `CommittedKept` | 4,208 | 10 |
| `Mut_CD` | a commit time is recorded only for an effect an owning run of a live case declares and whose undo has not started (DD33) | `Timed` | `CommittedKept` | 10,907 | 16 |
| `Mut_CV` | a conversion is recorded only while its undo has not started (DD33) | `Commit` | `CommittedKept` | 7,975,838 | 23 |
| `Mut_CS` | a conversion is recorded only for a run that stands (DD33) | `Commit` | `NoHeldCommit` | 18,291 | 12 |
| `Mut_KP` | a finished parent keeps what its child still declares (E4) | `Parent` | `ChildOfEndedKept` | 37,655 | 16 |
| `Mut_EK` | an effect an ended case keeps frees its key (DD34) | `EndKey` | `EntitledIsAdmitted`, a liveness property | 958 |  |
| `Mut_ES` | an admission records the ended effects of its key (DD34) | `UpdateTimed` | `KeyExclusive` | 29,269 | 17 |
| `Mut_ESC` | the same rule off, for a child that exists again | `Respawn` | `KeyExclusive` | 21,826 | 19 |
| `Mut_UP` | an orphan a live case replaces under an `update=` key gets no undo (DD35) | `Update` | `ReplacedNotUndone` | 4,188 | 13 |
| `Mut_UU` | an effect whose undo is in flight or `unknown` is not updated (DD35) | `UpdateChild`, 2 input changes | `TakenBackOnce` | 9,536 | 17 |
| `Mut_UA` | no undo is admitted for an effect while an admitted update replaces it (DD35) | `UpdateChild` | `TakenBackOnce` | 57,960 | 22 |
| `Mut_KL` | a finished parent keeps what the latest accepted run of its child declares, not every effect the child ever declared (DD36) | `Parent`, no crash and no lost response | `OrphanIsUndone`, a liveness property | 40,488 |  |
| `Mut_OG` | with `OR` off as well, the gate admits no commit while another effect of its obligation may write (DD37) | `Return` | `OnceObligation` | 20,268 | 16 |
| `Mut_OR` | a commit reads its obligation and declares the effect recorded for its issue (DD37) | `Return` | `ObligationIsAnswered`, a liveness property | 55,802 |  |
| `Mut_OU` | an `unknown` effect of an obligation yields to the reissue an operator chose (DD37) | `DecideReturn` | `ObligationIsAnswered`, a liveness property | 45,140 |  |
| `Mut_TN` | a timed wait waits on its timer alone (DD38) | `SleepMixed` | `WaitRecheckedBeforeDeadline`. `WaitWithdrawalHolds` checked alone is violated too: `w` arrives before the deadline and `e` is sent again | 244 | 8 |
| `Mut_TO` | maintenance keeps the newest done run (DD38) | `SleepLater` | `OutcomeKept` | 5,159 | 14 |
| `Mut_PH` | a run that continues a pending run holds the value it peeked (DD41) | `PeekAwait` | `PeekHoldsOnContinue` | 368 | 8 |
| `Mut_PS` | a peek in S holds while no read inside S moved, whatever the body read (DD41) | `PeekStepAwait` | `PeekHoldsOnContinue` | 227 | 7 |
| `Mut_TR` | a timed wait is accepted by a recheck, never at its record (DD38) | `SleepFlight` | `WaitRecheckedBeforeDeadline`. `AcceptedWasValid` checked alone is violated too: a wait recorded after its deadline passed in flight was never valid | 44 | 7 |
| `Mut_TP` | with `TR` off as well, a timed wait read its timer with a deadline after its `read_at` (DD38) | `SleepPast` | `WaitRecheckedBeforeDeadline`, `AcceptedWasValid` | 16 | 5 |

With F9 off and no resolution the failed effect is still kept out, by the conflict rule: it contends with its own reissue. The state test of DD6 is what keeps it out once an operator resolved the key in its favor.

A3, E1, F4, F5 and F7 have no mutation. A3 needs an effect declared in a sealed scope, which the spec does not have, and is proved in Lean. E1 is the Lean result on the recursion. F4 and F5 are excluded by the shape of the gate steps (K5.5), and F7 by assumption H5.

Witnesses. `./wit.sh all` checks that each config reaches the behaviors `witnesses.txt` lists for it, and the witnesses of DD38 are configs of their own, `Sleep_Witness*.cfg`, which `check.sh` runs and expects violated. Each line below is reached, with the length of the trace TLC found, so the properties are not vacuous over those behaviors.

| Config | Witness | The config reaches | Trace |
|---|---|---|---|
| `Tree` | `W_Compensated` | a compensated effect | 12 states |
| `Tree` | `W_TwoCompensated` | two compensated effects | 23 states |
| `Tree` | `W_ChildSealed` | a sealed child | 9 states |
| `Tree` | `W_Unknown` | an `unknown` effect | 6 states |
| `Tree` | `W_Failed` | a `failed` effect | 5 states |
| `Tree` | `W_FailedHolds` | a `failed` effect that keeps its key from a valid version that is not its reissue | 10 states |
| `Tree` | `W_RetryDropped` | an effect idle between two attempts that is no longer wanted | 6 states |
| `Tree` | `W_Retried` | an effect attempted again after a `retryable` refusal | 6 states |
| `Tree` | `W_Resent` | an uncertain effect that is sent again and confirms | 10 states |
| `Tree` | `W_RefusedUncertain` | a `retryable` refusal that leaves an effect uncertain | 10 states |
| `Tree` | `W_Maintained` | a deleted run | 9 states |
| `Tree` | `W_UndoWithdrawn` | an idle undo that stops being admissible before its first request | 11 states |
| `Tree` | `W_ConflictSeen` | a contended effect | 8 states |
| `Tree` | `W_UndoWaits` | an undo that waits | 11 states |
| `Tree` | `W_HeldOwned` | a held confirmed effect | 6 states |
| `Tree` | `W_Unsettled` | an unsettled child | 5 states |
| `Tree` | `W_BothConfirmed` | two versions of one key that both confirmed, the first compensated | 15 states |
| `Tree` | `W_UndoRetried` | an undo attempted again after a `retryable` refusal | 13 states |
| `Tree` | `W_UndoRetriedDone` | an undo that confirms on a later attempt | 14 states |
| `Tree` | `W_UndoRetryWithdrawn` | an undo between two attempts that stops being admissible | 13 states |
| `Tree` | `W_UndoFailed` | an undo that ends `failed` | 12 states |
| `Tree` | `W_UndoUnknown` | an undo that ends `unknown` | 14 states |
| `Tree` | `W_UndoResent` | an uncertain undo that is sent again and confirms | 14 states |
| `Tree` | `W_FinishedDropped` | a finished child that its parent dropped by an accepted run, its effect still confirmed | 15 states |
| `Tree` | `W_AcceptedOpen` | a case that is decided and not finished | 6 states |
| `Tree` | `W_Reaccepted` | a base that moves to a newer run | 11 states |
| `Tree` | `W_UnknownAnswered` | a clean effect that ends `unknown` at an `unknown` answer with no attempt left | 7 states |
| `Await` | `W_ChildSealed` | a sealed child | 8 states |
| `Await` | `W_Compensated` | a compensated effect | 14 states |
| `Await` | `W_Failed` | a `failed` effect | 7 states |
| `Await` | `W_Unknown` | an `unknown` effect | 8 states |
| `Await` | `W_ReissueConfirmed` | a confirmed reissue | 11 states |
| `Await` | `W_FailedReissued` | a confirmed reissue of a failed effect | 11 states |
| `Await` | `W_UnknownReissued` | a confirmed reissue of an `unknown` effect | 13 states |
| `Await` | `W_BothWritten` | an effect and its reissue that both wrote | 13 states |
| `Await` | `W_StandsUndecided` | a case that stands on a pending run and is not decided | 5 states |
| `Await` | `W_UnknownAnswered` | a clean effect that ends `unknown` at an `unknown` answer with no attempt left | 9 states |
| `Await` | `W_AwaitsDecision` | a case that stands on a run that waits for the operator's decision | 10 states |
| `Await` | `W_DecidedDone` | a case finished by a run that read the decision `done` for an `unknown` effect | 13 states |
| `Await` | `W_DecidedAbandon` | a run that failed on the decision `abandon` | 11 states |
| `Await` | `W_ReissueAwaited` | a run whose `ctx.maintain` declared the reissue on the decision and waits for its outcome | 11 states |
| `Await` | `W_ReissueReturned` | a case finished by a run whose `ctx.maintain` returned the result of the reissue | 17 states |
| `Await` | `W_ReissueWaitsAgain` | a run that waits again because the reissue ended `unknown` | 18 states |
| `Await` | `W_RecallAgain` | a next issue confirmed for a run that declared it in place of the compensated effect | 23 states |
| `Reissue` | `W_FailedReissued` | a confirmed reissue of a failed effect | 11 states |
| `Reissue` | `W_UnknownReissued` | a confirmed reissue of an `unknown` effect | 13 states |
| `Reissue` | `W_BothWritten` | an effect and its reissue that both wrote | 13 states |
| `Reissue` | `W_FailedHolds` | a `failed` effect that keeps its key from a valid version that is not its reissue | 8 states |
| `Reissue` | `W_ConflictSeen` | a contended effect | 7 states |
| `Reissue` | `W_Resolved` | a resolution | 2 states |
| `Reissue` | `W_FailedHandedOn` | a `failed` effect that yields its key to the version a resolution names | 10 states |
| `Step` | `W_StepSealed` | a sealed step | 5 states |
| `Step` | `W_StepSealedUnaccepted` | a step sealed for a run whose body is rolled back and not accepted | 6 states |
| `Step` | `W_ParentSealed` | a sealed case | 5 states |
| `Step` | `W_Maintained` | a deleted run | 10 states |
| `Step` | `W_RetryDropped` | an effect idle between two attempts that is no longer wanted | 6 states |
| `Operator` | `W_Resolved` | a resolution | 3 states |
| `Operator` | `W_UndoFailed` | a failed undo | 12 states |
| `Operator` | `W_FailedHandedOn` | a `failed` effect that yields its key to the version a resolution names | 12 states |
| `Order` | `W_TwoCompensated` | two compensated effects | 18 states |
| `Order` | `W_UndoWaits` | an undo that waits | 12 states |
| `Order` | `W_UndoUnknown` | an `unknown` undo | 16 states |
| `Order` | `W_UndoRetryWithdrawn` | an undo between two attempts that stops being admissible | 15 states |
| `Order` | `W_Maintained` | a deleted run | 9 states |
| `Order` | `W_AcceptedOpen` | a case that is decided and not finished | 5 states |
| `Order` | `W_Reaccepted` | a base that moves to a newer run | 10 states |
| `Pend` | `W_Unsettled` | an unsettled child | 5 states |
| `Pend` | `W_ChildSealed` | a sealed child | 8 states |
| `Pend` | `W_Compensated` | a compensated effect | 13 states |
| `Pend` | `W_StandsUndecided` | a case that stands on a pending run and is not decided | 4 states |
| `Pend` | `W_RaisedUnknown` | a run that failed on an `unknown` effect under on_unknown="raise", with no read of the decision | 9 states |
| `Saga` | `W_SagaPending` | a case that stands on a run pending on an undo it asked for | 11 states |
| `Saga` | `W_AskedUndoSent` | an undo attempted while a case owns its target | 11 states |
| `Saga` | `W_SagaSealed` | a saga finished by a run that found nothing left to undo, with a compensated effect | 19 states |
| `Saga` | `W_Compensated` | a compensated effect | 12 states |
| `Saga` | `W_TwoCompensated` | two compensated effects | 18 states |
| `Saga` | `W_AskedHeldByOwner` | an asked undo that waits because another case owns its target | 13 states |
| `Saga` | `W_AskedOrderWaits` | an asked undo that waits because an effect of its case went in flight after the run that asked read what was in flight | 12 states |
| `Saga` | `W_AskedWithdrawn` | an idle asked undo that stops being admissible before its first request | 11 states |
| `Saga` | `W_AskedThenOrphan` | an undo a case asked for that is attempted for its target as an orphan | 20 states |
| `Saga` | `W_SagaUndoFailed` | a run that awaited its undo and saw it `failed` or `unknown` | 14 states |
| `Saga` | `W_UndoRetriedDone` | an undo that confirms on a later attempt | 15 states |
| `Saga` | `W_UndoWaits` | an orphan's undo that waits | 13 states |
| `Saga` | `W_UndoWaitsFlight` | a run whose `ctx.undo()` waits for an effect in flight | 9 states |
| `Saga` | `W_LateEffectUndone` | an effect that was in flight when `ctx.undo()` was called and is compensated when the saga ends | 21 states |
| `SagaRoot` | `W_SagaEnded` | a decided saga whose latest run found nothing left to undo, with an effect it declared compensated | 14 states |
| `SagaRoot` | `W_AskedUndoSent` | an undo attempted while a case owns its target | 9 states |
| `SagaRoot` | `W_AskedHeldByOwner` | an asked undo that waits because another case owns its target | 12 states |
| `SagaRoot` | `W_AskedWaits` | an asked undo that waits for another asker that is undecided | 16 states |
| `SagaPend` | `W_SagaEndedParentPending` | a saga that ended while its parent is pending | 18 states |
| `SagaPend` | `W_Resolved` | a resolution | 2 states |
| `SagaDecide` | `W_UndoWaitsDecision` | a run whose `ctx.undo()` waits for an operator's decision on an `unknown` effect | 11 states |
| `SagaDecide` | `W_UndoAfterDecision` | a saga that ended after the decision, the `unknown` effect left in place | 15 states |
| `SagaDecide` | `W_OwnUndoKeeps` | a case that declared the undo of an effect, declares the effect again and gets no next issue | 15 states |
| `SagaDecide` | `W_SagaSealed` | a saga finished by a run that found nothing left to undo, with a compensated effect | 17 states |
| `SagaDecide` | `W_UndoWaitsFlight` | a run whose `ctx.undo()` waits for an effect in flight | 9 states |
| `SagaLive` | `W_UndoWaitsFlight` | a run whose `ctx.undo()` waits for an effect in flight | 9 states |
| `SagaLive` | `W_SagaSealed` | a saga finished by a run that found nothing left to undo, with a compensated effect | 17 states |
| `SagaLive` | `W_UndoResent` | an uncertain undo that is sent again and confirms | 14 states |
| `SagaLive` | `W_LateEffectUndone` | an effect that was in flight when `ctx.undo()` was called and is compensated when the saga ends | 18 states |
| `Recall` | `W_RecallAgain` | recall, lift, recall again: the next issue confirmed for a run that declared it in place of the compensated effect | 17 states |
| `Recall` | `W_IssueTurned` | an undo that confirmed under a run that had declared its target again, which turns the issue key of that run | 15 states |
| `Recall` | `W_IssueDropped` | a next issue that was declared and withdrawn before its first request | 20 states |
| `Recall` | `W_IssueUndone` | a next issue that is compensated in its turn | 24 states |
| `Recall` | `W_UndoWithdrawn` | an idle undo that stops being admissible because the case declared its target again | 11 states |
| `Recall` | `W_Compensated` | a compensated effect | 12 states |
| `RecallAwait` | `W_RecallAgain` | the next issue confirmed for a run that awaited it in place of the compensated effect | 19 states |
| `RecallAwait` | `W_FailedReissued` | a confirmed reissue of a failed effect | 9 states |
| `RecallAwait` | `W_ReissueReturned` | a case decided by a run whose `ctx.maintain` returned the result of the reissue | 15 states |
| `Commit` | `W_Committed` | an effect recorded in commitments | 5 states |
| `Commit` | `W_StopKeepsCommit` | a stopped case whose committed effect stays confirmed | 7 states |
| `Commit` | `W_Converted` | a commitment recorded for an effect already past the gate | 10 states |
| `Timed` | `W_TimedCommitted` | a commit time recorded for a maintained effect | 5 states |
| `Stop` | `W_StopUndoes` | a stopped case whose maintained effect is compensated | 8 states |
| `EndKey` | `W_EndedFreed` | an ended case's effect frees its key, and another effect of the key is confirmed | 14 states |
| `Update` | `W_Updated` | an orphan updated in place | 13 states |
| `Update` | `W_UpdatedRedone` | the next issue of an effect an update compensated is confirmed | 19 states |
| `Parent` | `W_ParentKeeps` | a finished parent keeps a confirmed effect of its child after the child was stopped | 12 states |
| `Parent` | `W_KeptWithdrawn` | an effect that the child of a finished parent withdrew by an accepted run is undone | 16 states |
| `UpdateTimed` | `W_TimedCommitted` | a commit time recorded for a maintained effect | 5 states |
| `UpdateTimed` | `W_EndedReclaimed` | an ended effect that its case declares again while another effect holds its key | 15 states |
| `UpdateTimed` | `W_Updated` | an orphan updated in place | 13 states |
| `Respawn` | `W_EndedFreed` | an ended effect frees its key, and another effect of the key is confirmed | 14 states |
| `Respawn` | `W_EndedReclaimed` | an ended effect whose case exists again while another effect holds its key | 16 states |
| `UpdateChild` | `W_Updated` | an orphan of one case updated in place by a version of another | 15 states |
| `UpdateChild` | `W_UpdateWaitsUndo` | a version that waits because an undo of the effect it would replace is in flight | 14 states |
| `UpdateChild` | `W_Compensated` | a compensated effect | 13 states |
| `DecideUnawaited` | `W_ReissueConfirmed` | a reissue confirmed for a body that never awaited the `unknown` effect | 13 states |
| `CommitReissue` | `W_ReissueConfirmed` | a confirmed reissue of a commit | 13 states |
| `UpdateCrash` | `W_UpdateWaitsUndo` | a version that waits because an undo of the effect it would replace is in flight or `unknown` | 14 states |
| `SleepLater` | `W_WaitWithdrew` (`Sleep_WitnessWithdrew`) | an acceptance of a timed wait that removes an effect from `owned` | 13 states |
| `SleepLater` | `W_NextIssueSent` (`Sleep_WitnessNextIssue`) | the next issue of the effect a wait withdrew gets an `attempting` row, at or after the new deadline | 21 states |
| `SleepFlight` | `W_WaitPastDeadline` (`Sleep_WitnessCrossed`) | a base that is a pending run whose deadline the clock reached between the recheck and the write | 9 states |
| `Peek` | `FollowsPeek` (`Peek_Lag`) | a case that stands on a run whose peeked value is no longer current | 5 states |
| `SleepTwo` | `W_SentBeforeDeadline` (`Sleep_WitnessTwo`) | an effect a wait withdrew attempted before the deadline, on a snapshot where the second timer fired | 14 states |

Files: `Model.tla` is the spec. `mk.sh` writes the `.cfg` files, one entry per config. `check.sh` runs TLC on the named configs, or on all, and prints one line each. `wit.sh` runs the witnesses of `witnesses.txt`. Run:

```
cd formal/spec && ./mk.sh && ./check.sh
./check.sh Tree Mut_A2
./wit.sh all
```

A `Mut_` config, a `Sleep_Witness` config and `Peek_Lag` report `VIOLATED`, which is the wanted result, and `check.sh` marks each line `ok` when the verdict is the wanted one and `UNEXPECTED` otherwise.

### TLA+: `formal/spec/Replay.tla` and `formal/spec/Publication.tla`

Two modules beside `Model.tla`. A config names its module with a `\* MODULE` line. `Replay.cfg` and `Publication.cfg` check every property below with fairness on the worker, the record, the gate and publication; each mutation switches one rule off and must be violated.

| Config | Rule switched off | Property violated |
|---|---|---|
| `Mut_ReplayAbsent` | an absent value is recorded as a dependency (DD42) | `ReplayEquivalence` |
| `Mut_ReplayCutoff` | reuse compares the whole input state, not its visible part | `CutoffSound` |
| `Mut_ReplayChild` | a leaf's validity includes the keys its nested loop read | `NoStaleGate` |
| `Mut_ReplayEarly` | a transition's proposal is sent only from an admitted decision | `ProposalsArePrivate` |
| `Mut_ReplaySealRoot` | maintenance keeps the leaves a seal reaches | `SealedKept` |
| `Mut_ReplayLiveRoot` | maintenance keeps the leaves the latest run reaches after a seal | `PruneInvisible` |
| `Mut_ReplayForced` | a forced leaf runs again; it is not invalid (forced leaves dirty forever) | `Progress` |
| `Mut_PublicationOrder` | an event is published at the end of the stream (DD43) | `PrefixStable` |
| `Mut_PublicationBarrier` | the timeout waits for accepted events to be published | `RaceAgrees` |
| `Mut_PublicationOnce` | recovery publishes only events without a position | `OncePublished` |

### Lean: `formal/lean/Model.lean`

Lean 4.31.0, core only. `./check.sh` in `formal/lean` compiles the six record files to `.build/` and checks `Model.lean` against them. `Replay.lean` proves DD42: one-step reuse (`reuse_eq`), that an absent read is a dependency (`absent_read_is_a_dependency`), equal-state cutoff (`pick_eq`), the empty prefix (`incr_empty`), concatenation (`cold_cons`), nested expansion (`holds_append`), unreachable deletion (`prune_invisible`) and, by induction, `incr_eq_cold`: reusing recorded leaves that still hold gives exactly the cold evaluation. `./check.sh axioms` prints `#print axioms` for every theorem. 135 theorems, no `sorry`. Axioms: `propext`, `Quot.sound` and `Classical.choice`, the three of Lean core, and no other.

| Theorem | Statement |
|---|---|
| `levels_nest`, `decided_iff` | The levels nest. `decided` is "settled, and the latest run is accepted, done or a timed wait, did not fail and is not rolled back". |
| `sealed_accepted`, `sealed_done`, `sealed_owning`, `sealed_owns` | The sealed run is done and accepted: a finished case needs a done run. A finished case's owning run is its sealed run, and it owns what that run names. |
| `sealed_effect_not_orphan` | No effect of a sealed run is an orphan. |
| `finished_exists`, `finished_decided`, `stopped_not_base` | A finished case exists whatever its parent declares or records (DD16) and whether or not it was stopped, and is decided. A case that departed or was stopped and did not finish is no root (E2). |
| `record_sealed`, `late_record_invisible`, `record_world` | A record accepts nothing: it moves no base and writes no seal. Recording a run for a finished case changes nothing the engine reads. |
| `unaccepted_orphans_nothing` | No effect becomes an orphan when any case records a run without acceptance. |
| `orphan_only_if_decided` | An orphan a run the engine reads names was omitted by a newer accepted run, done or a timed wait, and every run after. |
| `wanted_has_standing_owner`, `held_never_wanted` | The gate's ownership conjuncts need a settled case whose latest run names the effect, did not fail and is not rolled back. |
| `no_undo_for_unsettled_declarer`, `no_undo_while_parent_redecides`, `no_undo_while_asker_undecided`, `decided_latest` | The undo wait over the one table `declared`, for declarers, parents and any depth. |
| `undo_newest_first`, `undo_one_at_a_time` | The undo order over the effect rows of `declared`. |
| `base_older`, `base_newer` | The base is the newest accepted run, whatever was recorded before or after it. |
| `maintenance_invisible`, `prune_invisible`, `late_maintenance_invisible` | Deleting the runs older than the base less the newest done run, or the runs recorded after a case seal, changes `owned`, `cases`, `settled`, `orphaned`, `stands`, `decided` and `outcome` not at all. |
| `acceptable_iff`, `mixed_wait_not_acceptable`, `mixed_wait_not_timed`, `past_due_not_timed`, `past_due_wait_rolled_back` | The wider `acceptable` (DD38): settled, unfinished, and a latest run that is done or a timed wait, unaccepted, not failed and not rolled back. A run that also waits on a key that is not a timer is not acceptable, and one whose timer is due at its `read_at` is rolled back from its record on. |
| `commit_admissible_obligation_free`, `failed_holds_no_obligation`, `commit_resolves_across_stays` | The gate condition of an obligation (DD37): a commit admissible in commit mode has no other effect of its obligation that is `attempting` or `confirmed`, and none `unknown` unless it is the operator-chosen reissue, and a `failed` effect holds nothing. A commit with an entry for its issue declares that entry in every stay and case of its scope. |
| `peek_not_live` | Changing the current value of a key that the latest runs only peeked changes none of `rolled_back`, `stands`, `decided`, `valid`, `acceptable` and `due` (DD39). |
| `holdsOf_outside` | A key whose premises were all made outside scope `sc`, or that the run only peeked, does not decide whether the peeks of `sc` hold (DD41). |
| `continue_holds_peeks` | When the peeks of `sc` hold, such a key may change and the next run still peeks in `sc` the value the latest run saw there (DD41). |
| `wait_declares_as_fired`, `wait_base_owns_run`, `outcome_survives_wait` | On a snapshot where the timer is absent, the awaited body and the body that reads `fired` and returns declare the same. A case decided on a timed wait owns exactly what that run declares and reaches. Accepting a timed wait changes no outcome. |
| `wants_latest`, `wants_held`, `uncontested_safe`, `key_not_taken_from_wanted` | The conflict rule of DD5. No effect takes a key from an idle effect that a case still wants, unless an operator chose it (DD19). |
| `compensated_iff`, `no_undo_not_compensated`, `compensated_frees_key` | `compensated` is the undo's `confirmed` row (DD22). |
| `final_never_admissible`, `admissible_key_free` | The key as a lock. An effect that is not idle is never admissible. |
| `gave_up_blocks`, `gave_up_keeps_key`, `not_reissue_blocked`, `blocked_not_admissible`, `failed_keeps_key`, `failed_yields_to_chosen`, `unknown_keeps_key`, `reissue_admissible` | The reissue rule of DD13 and the hold of DD24. A `failed` or an `unknown` effect keeps its key against every effect but its validly declared reissue. A `failed` effect also yields it to the version an operator's resolution names, and an `unknown` effect to no resolution. The reissue and the named version are admissible. |
| `attempt_needs_admissible`, `stale_attempt_stays_idle`, `uncertain_needs_window`, `attempt_keeps_final` | The attempt step as a function of the outbox state. |
| `unknown_needs_dirty`, `refusal_unknown_needs_dirty`, `dirty_never_failed_nor_idle`, `retryable_is_retried` | The answer table of K5.2, for all inputs. A refusal ends an effect `unknown` only after a request with no clean answer. |
| `unknown_answer_keeps_doubt`, `unknown_answer_is_counted`, `failed_needs_clean_refusal` | The answer `unknown` (DD27): it never writes `failed`, `idle` or `confirmed`, it ends the effect `unknown` with no attempt left, and an effect ends `failed` only on a refusal with every earlier request cleanly answered. |
| `asked_undo_needs_standing_asker`, `rolled_back_does_not_ask`, `no_asked_undo_while_other_owns`, `no_asked_undo_while_other_asker_undecided` | The asked arm of the undo rule (DD26): a standing asker, every owner, every other asker decided. |
| `undo_returns_clean`, `undo_waits_for_flight`, `asked_undo_newest_first`, `held_idle_not_in_flight` | One run of `ctx.undo()` (DD29). It returns only with nothing in flight and nothing left to undo. It declares an undo only with nothing in flight, and of the newest entry. It does not wait for a held idle effect. |
| `asker_not_waited`, `waited_is_asker`, `all_declarers_ask_no_wait` | The wait of an asked undo is a part of the wait of an orphan's undo, leaves out every case that asks, and is empty when every declarer asks, whatever their parents do. |
| `orphan_has_no_owner`, `undo_of_owned_needs_every_owner` | No `attempting` row for an idle undo, by either arm, while a case that exists owns the target and does not ask. |
| `reissue_needs_decision`, `undecided_waits`, `raise_reads_no_decision`, `reissue_arg_not_unknown` | `ctx.maintain` or `ctx.commit` on an `unknown` effect (DD28): a reissue only in the `wait` mode and on `reissue`, a wait exactly when there is no decision, no read in the `raise` mode, and no error of an `unknown` effect accepted by `reissue=`. |
| `unlisted_is_unknown`, `refusal_is_promised`, `listed_retryable_counts` | The lists `retryable=` and `permanent=` (DD31): an unlisted exception is `unknown`, a refusal is one of the SDK's types or a listed type, and a listed `retryable` type is read by the answer table like any `retryable` refusal. |
| `issue_after_undo`, `own_undo_keeps_issue`, `engine_undo_released`, `gave_up_no_issue`, `issue_is_first_unreleased`, `released_frees_key` | The next issue (DD30): only past an effect the engine compensated, never for a case that declared the undo, never past a `failed` or an `unknown` effect, the first issue that is not released, and a key the released issue does not hold. |
| `commit_not_redone`, `failed_commit_reissue`, `commit_reissue_arg_failed_only`, `undone_kept_iff`, `undone_reissue_possible` | A commit declares no next issue unless it passes `reissue=`, which takes the error of a `failed` effect only, and the reissue of a failed commit is admissible against it (DD32, E6). A compensated issue is kept exactly when the case declared its undo. `reissue=` accepts the `EffectUndoneError`, and the kept issue holds no key. |
| `committed_not_orphan`, `kept_by_parent_not_orphan`, `undoable_not_committed`, `no_undo_of_committed` | A committed effect, and an effect a finished parent keeps for its child, is never an orphan, and `undoable:` never lists a committed effect (E3, E4, C1, C2). |
| `kept_iff`, `withdrawn_not_kept`, `unaccepted_not_kept` | What a finished parent keeps (DD36): exactly what the child's latest accepted run declares. An effect that run omits is not kept, whatever earlier runs declared, and a child with no accepted run has nothing kept. |
| `ended_frees_key`, `updating_frees_key`, `claims_blocks`, `claims_live` | Keys among live cases (DD34, DD35): an ended effect and an orphan being updated claim no key, and among live cases a claim is the lock of K5. |
| `marks_grow`, `admission_marks_ended`, `marked_frees_key`, `ended_never_reclaims` | Ended is recorded (DD34): `ended` only grows, an admission records every ended effect of its key, and a recorded effect claims no key at any later instant, whatever `ended_now` says then. |
| `update_waits_for_undo`, `undo_waits_for_update`, `settled_undo_allows_update` | An effect is taken back once (DD35, U5): no update while an undo of the effect is `attempting` or `unknown`, no undo while an admitted update replaces it, and an idle or `failed` undo keeps no update away. |
| `rolled_back_does_not_convert` | A case whose latest run is rolled back or failed converts nothing (DD33, C3). |
| `undo_retry_waits`, `undo_retry_newest_first` | What the attempt step gives an undo (DD15): no `attempting` row for an idle undo while an asker is undecided or out of the undo order. |
| `seal_is_final`, `cases_converges` | A seal is the first acceptance of its scope and stays whatever rows follow. `cases_converges` is restated from `Recursion.lean`. |

The remaining eleven theorems are lemmas of these. That commitments are written only where K9 says, and that a commitment and an undo exclude each other, are TLC's (C1). The order of an asked undo is stated in Lean over the two lists `ctx.undo()` reads, and that a run which asks stands only while those reads hold is TLC's, as is the liveness of the asked arm (L7). Two facts about reachable states are TLC's and not Lean's: an accepted run is done or a timed wait (O1), and acceptances are written in version order (X2). The retention of the run a scope seal names (M2) is also TLC's alone: the Lean state has runs and no scopes.

## 11. What the model does not guarantee

- **The residue after a read.** An `attempting` row and an acceptance each stand on a read. A change committed after the read does not stop the write that follows, and a change after an `attempting` row does not stop its request. An undo whose request started before a case owns its target again runs to its end. So does an undo a case asked for whose request started before the run that asked was rolled back: the target is `compensated`, and a re-run that wants it passes its `EffectUndoneError` as `reissue=`.
- **A re-run between the acceptance of an ending run and its seal.** They are one row. A run that asked to end and was accepted on a recheck finishes its case, also when an input changes between the recheck and the write.
- **First through the gate.** A version that does not exist yet cannot contend. Of two versions declared at different times, the first to get its `attempting` row takes the key.
- **Liveness under hold.** A case that stays pending on anything but time, failed or rolled back keeps what it holds, keeps a contended key contended, and keeps the undos of what it asked for waiting. This includes a case that waits on an approval unrelated to the effect, and a parent of a child that was dropped. L5 and L6 state exactly what is admitted and undone.
- **A saga under a shared effect.** `ctx.undo()` waits while another case owns the target and while another asker is undecided. L7 states exactly when the undo is sent.
- **A saga that waits for its own effects.** `ctx.undo()` waits while an idle effect its run names is held at the gate, by a conflict, a pause, a budget or a key another version holds, and while an `unknown` effect its case owns has no decision. L8 states when the wait ends without a person.
- **What `ctx.undo()` leaves in place.** It undoes confirmed effects. An effect the case owns that is `unknown` is not undone, whatever the operator decided, also on `done`. An effect that only an earlier owning run named and that another case has admitted later is that case's.
- **A write repeated after an undo.** A maintained effect that the engine undid and that a body declares again runs again, under its next issue. This can repeat a money movement: a refund maintained while a chargeback is open is reversed and paid again as the chargeback opens and clears. A write that must not repeat is committed (DD32).
- **A wait for time decides.** A body that awaits a timer and then declares has what it declared after an earlier firing withdrawn when the deadline moves ahead of the clock, and an undo and a redo follow (DD30, "A write repeated after an undo"). A write that must not repeat is committed (DD38).
- **The outcome of a waiting case.** The outcome is the output of the newest done run, and may describe what a later timed wait withdrew.
- **A peeked value lags.** The effects of a case follow its decision on current data for what its latest run read, and on that run's data for what it peeked, for as long as no premise changes. A peeked value takes effect on whatever change next runs the case: a lowered refund limit changes nothing until an unrelated edit runs the case, and then the refund flips. Peek what the decision may lag on, never what it must follow (DD39, `Peek_Lag`). A peek also holds across the runs that continue a waiting run, so after a long wait a decision can use a value as old as the wait (DD41).
- **A commit that varies.** A commit declared again with other arguments keeps the effect that was sent: the run declares it with the arguments it was sent with. The engine records a notice. It does not send the new arguments.
- **A commit time against a withdrawal.** A maintained effect with a commit time is committed only if its case still owns it when the time passes and no undo of it has started. One withdrawn just before is undone, one withdrawn just after stays.
- **An ended effect stays ended.** An effect recorded as ended holds no key again. A case that declares it again owns a confirmed effect that locks nothing, and another case's version of the key runs beside it.
- **A version behind an undo.** A version of an `update=` key that arrives while an undo of the effect it would replace is in flight waits, and then runs as the action, not as the update. If that undo ends `unknown` the version waits for an operator.
- **What a stop leaves.** A stop undoes what the case maintained and did not commit. It does not undo commits, nor anything of a case that ended, nor what the latest accepted run of a child declares once its parent ended. Such an effect of a stopped child is not committed and has not ended, so it keeps its key, and nothing undoes or updates it.
- **A row that returns.** A row back within its grace resumes its case. One back after it is a new case. It commits again what the old one committed only for an obligation whose scope is the case (`once_per="case"`): with the default, the row, it finds the commit made and sends nothing (DD37). It sees nothing else of the old case's outcomes.
- **The next issue for a case that asked for the undo.** A case that ever declared the undo of an issue keeps that issue, also when the undo was in the end sent for the target as an orphan. It reissues with `reissue=`.
- **An operator's attention after an unclassified exception.** An action body that raises an exception it does not classify ends its effect `unknown`, also when it raised before any request. Nothing but the body's own classification tells the two apart (DD27).
- **A key after a failure.** A `failed` effect keeps its key against every version but its reissue and the version an operator's resolution names (G15). A case that wants another version of the key declares it as the reissue, uses another key, or waits for an operator.
- **One write per key after the reissue of an `unknown` effect.** The effect and its reissue may both have written. The operator who decides the reissue accepts that (H9, DD13).
- **An undo that ends `failed` or `unknown`.** Its target stays `confirmed` and keeps its key. An `unknown` undo may have written, so the target may be undone at its system while the outbox says `confirmed`. An operator decides from `stuck_compensations`.
- **An uncertain undo is sent again.** An undo whose attempt is uncertain is sent again inside its window even when a case owns its target again. It may have run, so the gate finishes it (K5.1).
- **A fresh budget of attempts.** `max_attempts` bounds the requests of an effect ID over its whole life. An effect that was refused, dropped and declared again does not start a new count.
- **A window of 0 at least once.** A crash between the `attempting` row and the request cannot be told from one after it. A `NotIdempotent` effect ends `unknown`.
- **Atomic effects.** The effects of one run are not admitted together.
- **Several runtimes.** Every property assumes H2. The model has no reservation row for a key or a seal that a design with several runtimes could start from (DD7, DD18).

## 12. Simplification record

This model merges four proposals, each a complete checked model under `formal/simplify/`, into the model of commit 67fc3a7, called the baseline here.

The score and the state counts of this section are those of the merge, before DD26 to DD31. Section 10 has the results of the model as it is, and DD24 has the rule for a `failed` effect and an operator.

### What was taken from each proposal

| Change | From | Section |
|---|---|---|
| The case seal is the acceptance of a run that asked to end. One check, one row, one Settler job | `levels` C1, `state`, `scratch` | DD1, K7 |
| Acceptance is read through `base(c)`. The levels nest. `completed` and `visible` are gone | `levels` C2 to C4 | DD1, DD3 |
| No reservation for an effect | `gate`, `state`, `scratch` | DD18 |
| A clean refusal returns the effect to idle, which holds no key. No `released` state. The count never restarts | `gate`, `scratch` | DD19, DD10 |
| One `Attempt` step and one answer table. The class is a window length | `gate` | K5.1 to K5.3, DD9, DD10 |
| One `declared` table | `state`, `scratch` | DD21 |
| `compensated` is a view of the undo's `confirmed` row | `state` | DD22 |
| A seal's output is read from its run, and scope seals are rows of `accepted` | `state` | DD23, DD11 |
| A target may refuse a request for an effect it already wrote | `gate` | H5, DD20 |

Not taken: the undo wait over `stands` (`levels`, `Try_L2`), a `failed` effect that frees its key (`gate` and `scratch` experiments), ownership read from a versioned `declared` table (`scratch`), `blocks` without the validity of the reissue (`scratch`), and K8 folded into H6 (`scratch`). DD3, DD24 and DD25 give the reasons.

New in this model: property G15 with `Mut_FK`, and the witness `W_FailedHolds`.

### Score

| Measure | Baseline | This model |
|---|---|---|
| Rules | 8, plus maintenance and recovery | 8, plus maintenance and recovery |
| Numbered parts of K5 | 7 | 5 |
| Jobs of K7 | 3: accept, case seal, scope seal | 1, with a scope |
| Stored tables the rules read | 8: `runs`, `intents`, `seals`, `accepted_runs`, `effect_declarers`, `case_declarers`, `outbox`, `conflict_resolutions` | 6: `runs`, `intents`, `accepted`, `declared`, `outbox`, `conflict_resolutions` |
| Outbox states | 9: `none`, `admitted`, `released`, `attempting`, `retryable`, `confirmed`, `failed`, `unknown`, `compensated` | 5 stored: `idle`, `attempting`, `confirmed`, `failed`, `unknown`. `compensated` is derived |
| Outbox row kinds written | 8 | 5 |
| Transactions that write two rows together | 1: undo `confirmed` with target `compensated` | 0 |
| Derived relations, rows of section 3 | 29 | 29. Out: `visible`, `completed`, `eligible`, `sealable(c, '')`. In: `base`, `finished`, `sealed(c, S)`, `state` |
| Relations with an arm for a finished case | 5 | 1: `latest` |
| TLA+ variables | 27, plus the run flag `acc` | 24 |
| TLA+ actions | 17, of which gate 6 | 13, of which gate 2 |
| Spec lines, all / without comments and blanks | 909 / 568 | 951 / 557 |
| Rule switches | 20 | 33 |
| Properties checked by TLC | 37 | 41 |
| Mutation configs | 20 | 34 |
| Witnesses | 37 | 59 |
| Lean theorems / lines | 40 / 588 | 57 / 842 |

The spec file is not shorter: it carries 13 more rule switches, 4 more properties and the witnesses of all four proposals. The definitions it checks are fewer. The Lean file is longer because a derived fact needs a lemma where a stored fact was a hypothesis.

Distinct states at the same bounds. The counts fall because states that no rule tells apart are one state: an acceptance flag on a run older than the base, a reservation, a released effect, a case that is accepted and not yet sealed.

| Config | Baseline | This model |
|---|---|---|
| `Tree` | 870,017 | 140,614 |
| `Await` | 1,883,994 | 458,904 |
| `Order` | 1,244,757 | 335,680 |
| `Step` | 1,618,732 | 300,498 |
| `Pend` | 2,488,216 | 645,401 |
| `Operator` | 990,493 | 144,990 |
| `Reissue` | 581,692 | 169,180 |
| `Deep` | 10,740,031 | 1,665,472 |
| `Stale` | 8,782,849 | 632,348 |
| `Full` | 1,504,631 | 156,153 |

### Restated properties

Every property of the baseline's section 5 holds with the same meaning. The table lists each property whose text or TLA+ formula differs, and why the restatement is not weaker. A property that is not listed has the baseline's formula with `cseal[c]` read as `base(c)` of a finished case and the state names of this model.

| # | Restatement | Why it is not weaker |
|---|---|---|
| S1 | A finished case keeps its base, and the sealed run is kept with its content. A sealed scope keeps its run and its output | The baseline's clause under the map of DD1, plus the content of the run. The output is a function of the run, so "the run is kept unchanged" is "the output never changes". Stronger |
| S3, O2 | Stated for every effect that has an `attempting` row and that no case owns | The baseline's set is `admitted`, `attempting`, `retryable`, `confirmed`. This set contains its image and also `failed` and `unknown` effects. Stronger |
| S4 | Adds "the case exists" | Stronger |
| S7 | The base of a finished case was valid | It is O1 for an ending run. Still checked |
| O1 | The base was valid, in every state | Every accepted run is the base right after its acceptance, and the history of valid runs only grows. Equivalent |
| O3 | "Was declared" reads the child row of `declared` | The same fact, in the merged table |
| O4, O5, G11, G13, U1 | "Passes its recheck or a retry recheck" reads "gets an `attempting` row while idle" | The baseline's two events are the two ways into `attempting` from a state known not to have written. Here they are one event, and the test runs at every occurrence. Equal |
| O5 | `decided` is `stands` and "latest is the base" | It implies the baseline's `decided`, and equals it on reachable states (Lean `decided_iff`). At least as strong |
| G1 | Not idle, and has an `attempting` row | The baseline excludes `none`, `released`, `admitted`. This also excludes the image of `retryable`. Stronger |
| G4 | Two parts: one holder among `attempting`, `confirmed`, `unknown`, and `RetryKeepsKey` | `admitted` does not exist. A `retryable` effect is idle here, and the second part is what its hold guaranteed: it keeps the key against every effect unless it is itself not admissible, in which case the baseline releases it. On requests sent and writes made the two statements allow the same behaviors. The exemption of a replaced effect is smaller: its reissue is not idle |
| G5 | The smaller exemption of G4, and `compensated` read from the undo | Equal or stronger |
| G6 | Checked against a target that may refuse after a write | Stronger environment |
| G7 | A final row never changes. A compensated effect stays compensated | The baseline lets `confirmed` change to `compensated`. Here the row stays `confirmed` and the derived state changes once. Equal on `state(e)` |
| G10 | Recorded at every `attempting` row for an idle effect that is not valid, has a conflict or is blocked | The baseline records it for a retry only and does not read the key. Stronger |
| G12 | "Never eligible, reserved or sent" reads "never admissible or sent" | No reservation exists, and `admissible` is the only way to a request for an effect that is not uncertain. Equal |
| U2 | An undo leaves idle only for a target with a `confirmed` row. A compensated effect has a `confirmed` row and an undo that wrote | The baseline's equivalence "target compensated exactly when the undo is confirmed" is the definition of `state`. Its clause for an undo that was reserved and released has no state here |
| M1 | The relations compared add `stands`, `decided`, `finished`, `base` and the step seal with its output | Stronger. `stale` deletes the runs of the baseline's two arms, less the run a scope acceptance names |
| L1 | Stable has no case-seal conjunct and reads `admissible` | A sealable case is acceptable. A `retryable` effect is idle: it is admissible, so the state is not stable, or it is not, which the baseline reaches by a release. Equal |
| L3 | "Newest run is accepted" reads "newest run is the base" | Equal |
| L4 | None stays `attempting`, none stays admissible between two attempts | The second half is the baseline's "none stays `retryable`" for an effect that would be retried. For one that would be released, the baseline's `released` is the same idle state. Equal |
| L5 | Entitled reads "idle", and spells `valid` out from `stands` | It also covers an effect between two attempts, and no rule switch weakens it. Stronger |

Why safety carries over from the baseline, beyond the TLC runs: map a state of this model to a baseline state by a case seal on the base when the base asked to end, `acc` true for every run that was the base, an `admitted` row inserted just before each `attempting` row of an idle effect, a `released` row for an idle effect with attempts that is not admissible, and a `compensated` row for the target of a confirmed undo. Up to the count restart of DD10 and the stronger environment of DD20, each step of this model maps to one or two baseline steps, and the baseline's derived relations agree under the map. The behaviors that are lost are schedules: an ending run accepted and not yet sealed, and a reservation that sits between its row and its recheck.

### Where two proposals met

Each row is a place where two proposals touch the same definition, and what this model does there.

| Where | Proposals | Resolution |
|---|---|---|
| `stale` and the run of a scope seal | `levels`: `stale` is the complement of `owning`. `state`: the output of a scope seal is read from its run | The base moves past the run that sealed a step, so the complement alone deletes it. `stale` keeps a run that a scope acceptance names (M2). The trace of `Mut_M2` is this case: step sealed by run 1, base at run 2, run 1 deleted |
| What the spec stores of `accepted` | `levels`: `base[c]` only. `state`: the set of (run, scope) rows | `base[c]` and one variable `sseal` for step S. X2 justifies keeping only the newest case-scope row. `state`'s clause "one acceptance per scope" stays for the step as "the sealed run and output never change" |
| Acceptance at the record, and as a view | `levels`: `Mut_A2`, acceptance at the record. `state`: `Mut_A2V`, acceptance as a view over `rollback` | Both kept. With `base` stored, the view of `Mut_A2V` is an operator over the kept done runs. It reads the changed reads of the newest run directly, since `rolled_back` reads `finished`, which reads the base |
| `compensated` in the gate steps | `gate`: `Send` writes `compensated` for the target of an undo. `state`: no such row | `Send` writes one row. `blocks`, `orphaned`, the outcome key and G4 to G7 read `state(e)`. G7 is stated on rows: a `confirmed` row never changes |
| A refusal kept in memory | `gate`: a variable `clean`, used only with F6 off. `state`: no variable | No variable. With F6 off a clean refusal writes no row and the next reader sees an uncertain attempt. `Mut_F6` and `Mut_UF6` still violate G8 |
| The state after a clean refusal | `state`: `retryable` holds the key, and a `released` row restarts the count. `gate`, `scratch`: idle, no key, no restart | Idle (DD19). `state`'s reason to keep `retryable` apart from `released`, unbounded retries after a restart of the count, does not arise: the count never restarts |
| Rule switches on admission | `levels`: `K4`, `L1` on the level an admission needs. `gate`: `H` on the ownership conjunct | All three kept. `Entitled` is spelled out from `stands`, so no switch weakens L5 |
| `Mut_C2m` | `scratch`: a versioned ownership row dies with its run | Ownership does not read `declared` here. The mutation is restated: every reader of `declared` reads the kept runs instead (C2 and C3V off), on `Order`, and M1 fails |
| The Lean state | `levels`: runs with `ends`, `base`, two declarer tables. `state`: one table `Decl`, `compensated` as a function, `Accept` rows. `gate`: `attempt` and `answer` | `levels`' state and levels, `state`'s `Declared`, `compensated` and `seal_is_final`, `gate`'s lifecycle with `undoOf` threaded through `blocks` and `admissible`. `failed_keeps_key` is new |
| `Deep` | `gate`: checked in four parts | Checked whole. With the other three proposals merged it has 1.7 million states |
| G15 and an operator | The decision allows "or one an operator chooses" | The merge checked G15 without the exemption. The model has it: DD24 |

## Stage 0 node experiment

[Node.tla](spec/Node.tla) models one owner, a changing driver, a wait, and one reversible hold. The two present routes A and B yield the same caller-visible value. Only A declares the hold. Absence permits an empty decision when coverage is ready. An attempt, its acceptance and the provider's confirmed state are separate facts. The model represents their current heads. Repeated publications toggle a bit so a faulty publication that leaves the old proof in place is observable.

| Condition | Rule | Negative control |
| --- | --- | --- |
| Current evidence supports an answer | Publication binds the exact proof, even on equal results. | `Mut_NodeProof` retains the previous proof on equality. |
| A new attempt is incomplete or coverage is lost | An explicit wait on A can request a set while its premises hold. Only current accepted omission can request a clear. | `Mut_NodeClear` admits cleanup from a stale decision. |
| Collection runs | Keep both the latest attempt and the accepted proof. | `Mut_NodeRetain` keeps the attempt alone. |

Run `formal/spec/check.sh Node Mut_NodeProof Mut_NodeClear Mut_NodeRetain`. Check that the base holds and each mutation violates the corresponding property. The [Lean lemmas](lean/Model.lean) in `MzAgents.Node` show that a pure caller can keep its answer on equal inputs while adopting fresh evidence and declarations, and that invalidity blocks clear. Run `formal/lean/check.sh` to check them.

This finite model abstracts a whole proof as a route. The [graph tests](../tests/engine/test_node_repair.py) exercise ordered child edges, shared descendants and stale replies. The [ownership tests](../tests/engine/test_node_ownership.py) exercise readiness, waits and confirmed operations. Neither the model nor these traces establish liveness, arbitrary graph equivalence or provider delivery guarantees.

## Stage 1 pinned reads

[Pin.tla](spec/Pin.tla) represents a correlated input with one bit. A source change can occur between any two steps. A worker fetches the second value at the first read's pin. Loss before recording discards the private result. Acceptance uses a fresh check and takes effect at that check conditional on the durable append succeeding. A later change invalidates the published evidence, even when a downstream consumer still sees the same value.

Run `formal/spec/check.sh Pin Mut_PinRead Mut_PinPublish Mut_PinEdge`. Mixing timestamps violates `Consistent`. Skipping the current check violates `NoStalePublish`. Dropping the producer validity dependency violates `NoStaleReader`. The Lean theorem `MzAgents.Pin.current_matches_source` covers any chain of unchanged witness values with current edges. These checks assume a single writer. They abstract transport, SQL execution and actual timestamps.

## Stage 2. Action admission

The latest attempt determines demand. The accepted head determines ownership. A return, future timer or confirmed departure can become an accepted head. A timer publishes its prefix and leaves the last return unavailable to dependent workflows. Expiry invalidates the timer. A departure has a negative driver witness and an empty decision. Duplicate input keys and incomplete coverage cannot authorize departure.

For an owner, SQL permits a difference only when the accepted head is the latest attempt and all its evidence is current. Cleanup compares every confirmed holding of that owner against the declarations of that head. A stale decision, blocked replacement or failed invocation cannot substitute an empty desired set. A valid suspended root authorizes only its pending requests. Terminal answers remove individual waits. A suspension with no remaining pending key triggers a fresh invocation. A consumed receipt is evidence for its exact operation ID.

A successful final eligibility read linearizes admission conditional on a durable insert. The operation records the request and first attempt together. No other writer may act on that schema. Unanswered operations exclude successors through crashes. Resolution appends a definitive answer under the same exclusion. A commit keeps its first admission permanently. A maintained resource takes a new sequence and ID for each transition. A refusal preserves the last success and suppresses the refused transition. A confirmed clear removes the applied value. A late success after withdrawal can therefore create a new cleanup request.

[Admission.tla](spec/Admission.tla) abstracts one valid or stale root waiting for two answers with a third unawaited declaration. It checks fresh authorization, narrow authority, exclusion after a lost acknowledgment and completion of the full wait set. Mutations disable each rule in isolation. The model permits indefinite uncertainty and makes no delivery guarantee. [Lean](lean/Model.lean) proves narrow authority and the empty-pending condition for arbitrary sets. The [live tests](../tests/engine/test_effects.py) cover payloads, sequence numbers, timer moves and recovery against Materialize.

## Stage 3. Freshness, admission and reclamation

An observation is scoped to the installed build, owner, provider name and version, and exact arguments. Only the newest generation can answer a lookup. Freshness ends at the exclusive expiry timestamp. A missing answer suspends the path. An expired consumed answer blocks the path, including downstream output readers. The first affected position selects refresh demand, so a changed guard takes precedence over later calls. The writer checks demand and generation before accepting an answer. A fresh equal answer restores the old witness. A changed answer triggers repair.

A step miss binds a completed read-only child to the end of a proposal. The writer checks the entire root prefix and child graph in a fresh snapshot before sealing. Its successful check linearizes the immutable insert. The next invocation consumes the seal without retaining private witnesses. The build, owner, helper and arguments define the seal. A later withdrawal preserves it.

The first operation row reserves one business charge and one provider attempt. Each retry and observation attempt has a distinct reservation. A report replaces reserved units with the measured cost. An unreported attempt keeps its reservation through the window. These limits assume one writer and an upper bound for hard reservations. Each cleanup call uses the cleanup lane. The database activates and retracts capacity at rolling time boundaries. A retry after uncertainty requires both remaining attempts and a provider guarantee lasting strictly beyond a full timeout. Only success or authoritative resolution can close an uncertain write. A later refusal is insufficient.

Maintenance uses the writer barrier from before snapshot selection through record and response handling. Accepted decisions, the last reportable return, latest attempts and demanded replacement proofs retain their exact child closures. A pruning marker protects against reuse while references disappear. Seals and current answers store independent values. Commitment identities, active charges, outstanding attempts and resource heads remain protected across every deletion. The barrier is local to one writer process and event loop.

[Provider.tla](spec/Provider.tla) checks the half-open freshness boundary, generation order, seal validation, competition for one unit and a retry timeout that reaches the edge of its window. Mutations remove these checks one at a time. [Lean](lean/Model.lean) proves the reservation bound, timeout exclusion and preservation of live entries. The [provider tests](../tests/baseline/test_providers.py) and [maintenance tests](../tests/baseline/test_maintenance.py) exercise the corresponding SQL and wire contracts with a live engine.

## Stage 4. Incremental loops

The question for a span is the owner-scoped loop seed, start, nominal width and exact incoming state. The answer is either incomplete or a triple of control, exclusive end and outgoing state. A leaf records a transition with the same ordered evidence, child references and authority as its enclosing callable. The loop seed includes the path, explicit inputs, initial state and callback identity within one immutable installation. A nested path includes its parent's seed and leaf position.

A width greater than one has a left child of half the nominal width. A left stop returns its boundary, even when it shortens the range. Only a full left continuation demands a right child of equal width with that exact position and state. A pending child leaves the parent incomplete. A gap marks the next unanswered question at a private batch boundary. Neither can be reused as a result. The root covers consecutive ranges of widths 1, 1, 2, 4 and so on until the first stop or suspension.

A valid equal boundary preserves the continuation, including any proposal carried in state. The replacement proof still supplies its own evidence and declarations. SQL repairs its ancestors by reference. A changed result reopens only the next justified question. An invocation can batch private answers at one pin. Losing the pin before recording loses every private answer. A subsequent input change invalidates the recorded path before a new admission can use it.

Candidate membership covers the latest and standing graphs plus fresh range repairs for the current attempt. Retaining a candidate grants no authority. Only the demanded prefix can await a receipt, refresh an observation or seal a step. A valid accepted decision owns declarations through its reachable evaluation IDs. Changing paths preserves shared IDs. Duplicate resource keys prevent publication and conflicting waits cannot authorize early admission. A future timer can accept the reached prefix. An open wait leaves the previous ownership standing.

[Span.tla](spec/Span.tla) checks two adjacent leaves with a changing left witness, a possible stop, a suspension and a pending proposal bit. The four mutations admit a right child after a stop, substitute a different state, demand a passive suffix or publish a stale answer. [Replay.tla](spec/Replay.tla) compares the complete four-leaf forest with a cold evaluation at the pin, including nested evidence. Its bounded scenario also checks progress, private proposals and maintenance. [Lean](lean/Model.lean) defines boundary composition and proves that a stop or suspension ignores the suffix and an equal boundary preserves its result and declarations.

## Local input journal

For each stream the abstract state is a finite sequence of pairs (request ID, text). A fresh append adds exactly one pair at the end and returns its positive position. An existing ID with equal text returns the original position. Changing the text fails. Both retry transitions leave the sequence unchanged. A claim is true exactly when that request owns position one. The stream includes the resource generation. There is no release in that generation.

The [journal](../src/mz_workflows/runtime/journal.sql) proposes a single key per stream and request ID at prefix zero. This models an immutable first write. After ordering, only its earliest proposal can survive, including when several share a timestamp. Dense ranks of surviving pairs in native timestamp and ticket order implement the sequence. Every later closure extends the existing order. A checkpoint preserves the original ordering pair and immutable body. [Journal.tla](spec/Journal.tla) abstracts retries as stuttering. [Lean](lean/Model.lean) proves prefix and first-position stability for arbitrary extensions. [The contention test](../tests/engine/test_journal.py) checks positions before and after collection.

## Bounded parallel workers (certification baseline)

Each runtime independently reads the installed dispatch view. A private invocation can overlap another invocation for the same owner. Only a certified writer can append a successor, publish, seal or reserve. The writer rechecks the owner predecessor, publication eligibility, seal or exact provider request as appropriate. Independent writers can run at different pins. A stale private proof has no authority to authorize an admission. The final validation read is the authorization point conditional on a successful durable insert. Live input can change after this cut.

An admission holds both owner and resource through delivery and settlement. Business and provider bucket claims cover each reservation or settlement write. These claims end before network delivery. A competing writer must see the reservation charge before deciding that a unit is still available. A caller never dispatches another executor's initial operation. Outstanding retries keep the original operation identity and frozen arguments. Only a provider with the required deduplication and result recovery contract can safely repeat an uncertain request.

A certified sweep blocks new outer writers, drains existing ones and stamps its final deletion boundary before releasing. Nested budget writers can finish during the drain. Speculative reads can overlap collection. After certification the writer drops any private result pinned at or before the last cutoff. [Cut.tla](spec/Cut.tla) checks exclusion, the drain and the cut against revival. Published roots remain retention roots. If a sweep loses its final write, recovery must stamp a new cut before releasing it.

[Pool.tla](spec/Pool.tla) explores two workers, two keys and one budget unit in a single window. Its three mutations violate owner uniqueness, capacity and pruning exclusion. [Lean](lean/Model.lean) proves the corresponding static conditions. [Transport tests](../tests/engine/test_parallel.py) exercise loss, capacity, shared identity, maintenance and real overlap. Neither proof establishes network progress or fairness.

## Optimistic certification (baseline)

[Certification.tla](spec/Certification.tla) models two speculative executors with the same predecessor competing for a single write. The validation cut follows durable announcement. Overlapping announcements can both lose. A writer that has passed validation keeps its identity visible until its writes are durable. A paused executor still conflicts. An interrupted executor may relinquish authority only if it cannot resume. An abandoned durable operation survives even if its executor never sends. The three negative controls remove overlap detection, predecessor validation and persistence before send. [Lean](lean/Model.lean) checks the interval argument and durable prefix preservation. The proof assumes strict serializable cuts, unique proposal identities and trusted writers. It does not prove fair scheduling or provider behavior.

## Native-order reservation cycle

The [runtime](../docs/protocol.md) assumes unique tickets, one uninterrupted ordering subscription, a single consumer of immutable reservations, stable limits and definitive replies. The [resolver](../src/mz_workflows/runtime/sql/prefix.sql) supplies an ordered prefix of accepted transactions. Submitted work has no authority until the prefix closes. Reservation and settlement advance the resource. Only reservations increase the cumulative amount for a quota. A rejected proposal changes neither.

A proof can publish a return only while its input witnesses and consumed receipts agree with current state. A closed reservation can send once if the exact proof still authorizes the target at the dispatch read. A skipped attempt settles to zero. After dispatch, the operation alone identifies the answer. Superseding the proof can retract a published result and request cleanup. It cannot prevent settlement. The reply uses the reservation epoch as its pin. A second settlement conflicts on the resource even if the first operation has been compacted.

[Cycle.tla](spec/Cycle.tla) starts with two proposals from the same prefix competing for one unit. It abstracts the resolver as serial closure, combines a skip with its refund and permits one independent meter write. Each owner's evidence may be revoked once. Under weak fairness for the finite transition system both attempts reach a terminal state. TLC checked 208 distinct states. Six negative controls admit early dispatch, overcommit, stale dispatch, resending on conflict, publication before settlement or a settlement blocked by revocation. The last breaks progress even with reliable workers.

[Lean](lean/Model.lean) proves `MzAgents.Cycle.capacity` for arbitrary finite histories of one bucket with bounded reservations, settlement and expiry. `MzAgents.Cycle.exact_reply` proves that one operation's send log is empty before dispatch or on skip, and contains its single exact reply through any number of conflicts and final settlement. These projections assume legal transitions. The [Materialize tests](../tests/engine/test_cycle.py) check the correspondence on concrete executions. A general refinement proof from SQL to these transitions is open.

## Native-order proof graphs

The [graph reference](../docs/plans/2026-12-14-native-graph.md) interprets a surviving evaluation ticket as one immutable batch of nodes and optionally a new root. Private nodes use fresh identities. Every child is an earlier member of the same verified batch or a previously visible node. Existing nodes keep their edges. Resolver closure admits or rejects the entire batch and root together. There is no dependency on the survival of a speculative sibling ticket.

[Lean](lean/Model.lean) proves `MzAgents.NativeGraph.append_closed` for an arbitrary edge relation under the two edge conditions above. `no_losing_descendant` then proves that every member reached from a winning root is itself a winner. These conditions concern immutable edges. Dynamic reads of another workflow depend on its currently selected producer and the producer's transitive evidence. They are checked separately by the shared graph and [integration tests](../tests/engine/test_native_graph.py).

[NativeGraph.tla](spec/NativeGraph.tla) abstracts two competing root batches, a changing leaf, a pinned repair and suspension. Equal parity permits the caller to keep its computation. The new edge must still bind the witness that supplied that parity. A suspended root keeps the suffix available for reuse and withholds its authority. TLC explored 147 states. The five mutations expose a losing batch, omit passive retention, expose passive evidence as current, authorize stale evidence or fail to replace an equal-valued child. [Replay.tla](spec/Replay.tla) and [Span.tla](spec/Span.tla) check the ordered loop rules separately. These checks establish safety in the stated projections. They do not prove end-to-end SQL equivalence or starvation freedom.

## Checkpointed conflict history

The [history experiment](../docs/plans/2026-12-14-history.md) assumes one maintainer, a closed prefix of complete timestamps, fresh ticket identities and trusted access sets. For each ordinary conflict key a checkpoint preserves the greatest surviving write epoch. An absent key has version zero. The ordinary conflict check passes iff every ordinary key it touches has version at most its pinned prefix. Versions in the tail advance only for survivors. Replacing the earlier prefix by its per-key maxima preserves the first tail verdict, hence its writes, and inductively every subsequent verdict.

[Lean](lean/Model.lean) proves `MzAgents.History.version_le`, `compact` and `same_verdict` for arbitrary finite lists of successful epochs, arbitrary pins and arbitrary sets of touched keys. [History.tla](spec/History.tla) compares the retained state with a serial oracle over two keys and four ordered proposals. A cut can advance behind the current tail. Every pin must agree on every key after each transition. TLC checked 1,195 states. Dropping a version, restamping at the cut, dropping the tail and allowing partial writes after a rejection each break agreement.

The SQL refinement additionally relies on private identities and graph reachability. A new batch or reservation has a fresh ticket. A duplicate settlement depends on its resource version even when the original operation is retired. An evaluator can bind only retained nodes. Its owner version conflicts with a change that removes such a node. A checkpoint keeps current and passive roots, detached repairs at the current version, and their transitive children. A forgotten verdict requires a fresh eligibility check. The [integration tests](../tests/engine/test_history.py) exercise these obligations on Materialize. Neither the scalar proof nor the bounded model establishes the entire SQL refinement, a memory bound for permanent keys or progress under contention.


## Shared quota admission

Let `T` be the cumulative sum of winning reservations on one lane, including charges since released. Let `U` be active usage and `C` its fixed capacity. A trusted reservation at a single pin records its cost `q` and ceiling `T + C - U`. In the closed order, let `D` be additional costs of earlier winners since that pin. Admit only if `T + D + q ≤ ceiling` on every charged lane and all ordinary keys pass. A loser advances no counter or version. This selects a deterministic greedy set, which can differ from the largest feasible set.

At admission, actual usage is bounded by `U + D`. Settlement, skips and expiry only reduce it, provided the reported usage fits the reservation. The inequality therefore implies `usage + q ≤ C`. Refunds and expiry affect new quotes without changing existing ceilings. Replacing the closed debit history by one total per key preserves the same predicate for all later and still pending proposals. Replacing it with current usage would let a stale quote spend a released unit twice under its original ceiling.

[Quota.tla](spec/Quota.tla) explores 340 states with three proposals, two overlapping unit lanes, refunds and compaction. Its three negative controls permit overcommit, charge a partial loser, or forget refunded debits at compaction. [Lean](lean/Model.lean) proves `MzAgents.Quota.safe`, `refund` and `compact` for arbitrary natural costs. [Materialize tests](../tests/engine/test_quota.py) check multiple weighted lanes, exclusive resources and old quotes across skips, refunds and checkpointing. These are bounds on admission, not proofs of optimal packing, liveness or resource cost.

## Shared resource lifecycles

The native engine keys an action by its name and deterministic business key. A successful holding has one owner, an exact target, a receipt and a continuous start time. A replacement by that owner changes the target and receipt while preserving the start. A refused replacement leaves the holding in force. A refusal for a maintain is retained by resource, owner and target until the next successful transition. This keeps competing refusals from invalidating each other, including across checkpoints. Only a complete decision by its owner can authorize release by omission. A successful release clears the start. A missing update handler leaves an incompatible request waiting.

Commit on an absent resource creates a permanent result. On an exact holding of the caller it requests a local transfer. A positive promotion delay on a maintain grants the same authority once the start plus delay has elapsed. Both paths require a live declaration, exclusive resource reservation, matching owner and target, and fresh authorization at delivery. The transfer copies the held receipt and its provider operation identity with zero provider calls or charges. Existing receipt witnesses therefore remain valid. It cannot spend against an obsolete resource version or retract a permanent result. The age test measures the continuous confirmed holding, including time spent waiting for a fresh decision. Delivery authorization is the decision point. A change after authorization can precede publication of the result.

An immutable saga command is one workflow row. Its forward commitments cannot promote a hold. Replaying the command pushes only successful commits acquired by that row. Reuse by another command gives no compensation right. A witnessed refusal permits exactly the top inverse, with a separate permanent key derived from the acquisition operation. A refused inverse ends traversal. Neither removal of the command nor a missing answer supplies a refusal. The application must keep the command unchanged and present. Compensation records a distinct business operation and gives no isolation.

[Life.tla](spec/Life.tla) checks 768 states for two potential owners, delayed promotion, replacement, invalidation, release and an independent three-receipt saga prefix. Six mutations allow early, foreign or stale promotion, release of permanent state, compensation of borrowed work or repeated refusal of an unchanged request. [Lean](lean/Model.lean) proves the exact transfer guard, preservation of the start through update, permanence under replacement and reverse selection of owned operations for arbitrary lists. [Lifecycle tests](../tests/engine/test_lifecycle.py) exercise the SQL and WebSocket implementation. These projections assume the common reservation and settlement rules and do not prove external provider behavior.

## Local freezes and step replay

A local freeze retains an existing encoded answer with no external execution. A seal takes a validated child result. Promotion copies an exact hold while preserving its provider receipt identity. The installed engine reserves, checks current authority after admission and settles either the copy or a skip. The [experimental combined transaction](../docs/plans/2026-12-14-freezes.md) checks authority at a relay pin before publishing the batch and additionally rejects conflicts on proof and resource keys reached transitively.

[Freeze.tla](spec/Freeze.tla) checks one candidate against one possible earlier invalidating writer and a changing external premise. TLC explores 56 states. The two decisions agree if authority is the same at the two reads under this abstraction. Omitting the fresh read or coverage of the root, a producer or the resource violates authorization. The expected `Freeze_Witness` counterexample separates the decisions when authority changes. The model abstracts away conservative conflicts, which can also postpone a valid combined freeze.

[Lean](lean/Model.lean) proves that a successful guarded copy has no earlier invalidating change if the guard set covers all such changes. It also proves that one immutable early decision cannot satisfy both later authorization outcomes. Neither result proves guard completeness for all node graphs. The [Materialize tests](../tests/engine/test_freezes.py) exercise the refinement and two deliberately incomplete variants. The installed contract remains unchanged.

A proposed step ends its trace with a child call. Once the seal exists, the terminal slot wakes the caller even if that child has since become stale. Every earlier guard and ordinary call retains its original position and priority, including another use of the same child. A fresh trace consumes only the sealed value at that step. [SealReplay.tla](spec/SealReplay.tla) checks both kinds of use and guard changes. The Lean theorem `sealedPrefix` characterizes when a list of issues has no earlier slot. Neither rule moves the delivery authorization point.
