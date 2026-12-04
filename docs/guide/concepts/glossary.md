# Glossary

Every term the mz-workflows documentation uses, with a plain definition and a link to the page that explains it. Other pages use these words in exactly these senses.

| Term | Definition | Page |
|---|---|---|
| **accepted** | A run, or a step, iteration or choice of a run, that a second check made after its record found still valid. An acceptance is a stored row and is never undone. | [Acceptance and seals](acceptance-and-seals.md#acceptance) |
| **action** | A kind of external write, declared with `@action`: its business key, settle window, idempotency class, retry policy, undo and update. | [Effects](effects.md#actions-and-effects) |
| **admitted** | The state of an effect the gate has let out, before its request is sent or answered. | [Effects](effects.md#the-life-of-an-effect) |
| **askers** | The cases that ever declared an effect, and their parents to any depth. An orphan's undo waits until every asker that still exists is decided. | [Undo](undo.md#why-an-undo-waits) |
| **attempt** | One request the gate sends for an effect. Recorded before it is sent. | [Effects](effects.md#attempts) |
| **attempting** | The state of an effect whose request may be in flight. | [Effects](effects.md#the-life-of-an-effect) |
| **base** | The newest accepted run of a case. | [Acceptance and seals](acceptance-and-seals.md#acceptance) |
| **body** | The async function decorated with `@wf.run` that a run executes from the top. | [How it works](how-it-works.md) |
| **business key** | The argument fields an action names with `key=`, which identify the business object an effect acts on. The gate allows one write per action and business key. | [Effects](effects.md#business-keys-versions-and-conflicts) |
| **case** | One instance of a workflow, named by (workflow, case ID). For a workflow with `cases=`, one stay of a row. The unit the engine schedules. | [Runs and reads](runs-and-reads.md#cases) |
| **case seal** | The acceptance of a run that returned `ctx.end`. It ends the case. | [Acceptance and seals](acceptance-and-seals.md#ending-with-ctxend) |
| **child** | A case declared by another case with `ctx.child`. | [Parents and children](parents-and-children.md) |
| **clean refusal** | A refusal of an effect whose earlier requests were all refused. Only a clean refusal can make an effect idle or `failed`. | [Effects](effects.md#refusals) |
| **commit** | To declare an effect with `ctx.commit`: do this one time. Sent once for its obligation (action, business key and `once_per` scope, the row by default), and a fact once sent. Until sent, withdrawn if a run stops declaring it or the row leaves. | [Effects](effects.md#maintained-and-committed) |
| **committed** | An effect that is permanent: committed with `ctx.commit`, or maintained and then committed by `ctx.end`, `commit_after=` or `commit_at=`. The engine's `committed` view lists them. | [Effects](effects.md#maintained-and-committed) |
| **compensated** | The state of a confirmed effect whose undo confirmed. Its business key is free. A case that did not ask for the undo declares the next issue in its place. | [Undo](undo.md) |
| **confirmed** | The state of an effect the target wrote. Final. | [Effects](effects.md#the-life-of-an-effect) |
| **conflict** | Two versions of one business key that cases want at once. Held for an operator under `on_conflict="hold"`. | [Effects](effects.md#business-keys-versions-and-conflicts) |
| **decided** | A case that stands and whose latest run is its base. The bar for an undo of what it asked for. | [Ownership](ownership.md#decided) |
| **declare** | To state, during a run, that the case wants an effect, a child or an answer. Nothing happens at that line. | [Runs and reads](runs-and-reads.md#declarations) |
| **done** | A run whose body returned, with `ctx.end` or a plain value. As a case status, a case that ended with `ctx.end`. | [Runs and reads](runs-and-reads.md#run-statuses) |
| **due** | A case that exists, is live, and has no run or a rolled-back latest run. The engine runs it. | [Runs and reads](runs-and-reads.md#run-statuses) |
| **effect** | One declared external write: an action with particular arguments, maintained or committed. | [Effects](effects.md) |
| **end** | To end a case with `return ctx.end(value)`. It keeps nothing by itself: the ending run commits what stays, and a run that ends while it maintains fails. `value` is the case's result. A case also ends when its row leaves the view or `client.stop` stops it. | [Acceptance and seals](acceptance-and-seals.md#how-a-case-ends) |
| **ended** | A case that ended: with `ctx.end` (status `done`), because its row left (status `ended`), or by `client.stop` (status `stopped`). Nothing re-runs. | [Acceptance and seals](acceptance-and-seals.md#how-a-case-ends) |
| **exists** | A case that is a live root, ended with `ctx.end`, or is declared as a child by an owning run of an existing case. | [Ownership](ownership.md#levels-of-certainty) |
| **failed** (run) | A run whose body raised an exception it did not catch. | [Runs and reads](runs-and-reads.md#run-statuses) |
| **flap** | Data that changes and changes back. | [Reacting to change](reacting-to-change.md#flaps) |
| **gate** | The part of the engine that sends effects, once per business key. | [Effects](effects.md#the-gate) |
| **grace** | How long a row may be gone from the cases view before its case ends, set with `Workflow(grace=)`. A row back within it resumes the same case. | [Time](time.md#grace) |
| **held** | A declaration the case still owns but does not want through a run that stands. Not sent if unsent, not undone if confirmed. | [Ownership](ownership.md#withdrawn-held-orphaned) |
| **idempotency key** | The effect ID, passed to the action body so the target can recognize a repeated request. | [Effects](effects.md#identity-by-content) |
| **idempotency window** | How long the gate may send an uncertain effect again with the same idempotency key. `Idempotent(ttl=)` sets it, and `NotIdempotent()` is a window of 0. | [Effects](effects.md#the-idempotency-window) |
| **idle** | The state of an effect known not to have written: unsent, or refused cleanly with attempts left. Holds no business key. | [Effects](effects.md#the-life-of-an-effect) |
| **issue** | A number in a maintained effect's identity. Every `ctx.maintain` reads which issue of the effect its case uses. A reissue, or a declaration after the engine undid the effect, uses the next issue, which is a new effect ID. | [Effects](effects.md#an-undone-effect-declared-again) |
| **key** | The name of one value a body can read: a row field, an answer, a timer, an outcome. | [Runs and reads](runs-and-reads.md#keys-and-reads) |
| **lapsed** | A maintained effect the engine undid because its reason went away: a run stopped declaring it, or its row left. | [Undo](undo.md#compensating-orphans) |
| **live** | A case that has not ended. Its reads count, and it runs again when one changes. | [Acceptance and seals](acceptance-and-seals.md#how-a-case-ends) |
| **live read** | A read of a case's latest run, outside every sealed scope, that the engine still checks. | [Reacting to change](reacting-to-change.md#validation-never-stops) |
| **lost response** | An attempt for which no answer reached the runtime. The effect is uncertain. | [Effects](effects.md#attempts) |
| **maintain** | To declare an effect with `ctx.maintain`: this should be so for as long as the case says it. Undone when an accepted run stops declaring it or the row leaves, done again when a run declares it again, and committed when the case ends with `ctx.end`. | [Effects](effects.md#maintained-and-committed) |
| **maintained** | An effect in force that can still be undone. | [Effects](effects.md#maintained-and-committed) |
| **materialized agent** | The concept mz-workflows implements: a decision in ordinary Python, run again when the data it read changes, whose actions the engine keeps in line with its latest decision. Written as a `Workflow`, with one case per instance. | [Compared with durable workflows](compared.md) |
| **notice** | A commit a live run declares again with other args than the ones sent. Nothing is sent for it. Listed in the engine's `notices` view. | [Effects](effects.md#identity-by-content) |
| **orphan** | A maintained effect that was sent, is not committed, and that no case owns. Undone by its action's undo. | [Undo](undo.md#compensating-orphans) |
| **outcome** | What a live case's newest done run returned, or the value it ended with. `client.outcome` reads it. | [Acceptance and seals](acceptance-and-seals.md#how-a-case-ends) |
| **owned** | Declared by an owning run of a case: a run from the case's base to its latest run. | [Ownership](ownership.md#what-a-case-owns) |
| **pending** | A run that awaited a key that is absent. | [Runs and reads](runs-and-reads.md#run-statuses) |
| **read** | The body looking up one key in its snapshot. Recorded with the value seen. | [Runs and reads](runs-and-reads.md#keys-and-reads) |
| **reissue** | Declaring a `failed` or `compensated` effect again under its next issue with `ctx.maintain(..., reissue=)`, or a `failed` commit with `ctx.commit(..., reissue=)`. | [Effects](effects.md#reissue) |
| **result** | How a case ended: the value it passed to `ctx.end`, or the error of its failed run. `client.result` reads it. | [Acceptance and seals](acceptance-and-seals.md#ending-with-ctxend) |
| **rolled back** | A run some of whose recorded values have changed. Nothing is reversed: the case runs again. | [Runs and reads](runs-and-reads.md#run-statuses) |
| **root** | A case that comes from a view row, `client.start` or the engine, not from a parent. | [Runs and reads](runs-and-reads.md#cases) |
| **run** | One execution of a case's body, from the first line, against one snapshot. | [Runs and reads](runs-and-reads.md#runs) |
| **saga** | A workflow that unwinds its own confirmed effects with `ctx.undo()` when a later one fails. | [Undo](undo.md#sagas-ctxundo) |
| **sealed** | A step, iteration or choice whose result is fixed by an acceptance. Later runs read the result instead of executing it. | [Acceptance and seals](acceptance-and-seals.md#steps) |
| **settle window** | How long an effect must stay declared before the gate sends it, set with `settle=`. Unrelated to "settled". | [Reacting to change](reacting-to-change.md#the-settle-window) |
| **settled** | A case that is a live root, ended with `ctx.end`, or is a child declared by the latest run of a parent that stands. Its steps may be sealed. | [Ownership](ownership.md#settled) |
| **snapshot** | The values of every key a run reads, all at one instant. | [Runs and reads](runs-and-reads.md#the-snapshot) |
| **stands** | A settled case whose latest run neither failed nor is rolled back. Its effects may be admitted and its runs may be accepted. | [Ownership](ownership.md#stands) |
| **stay** | One visit of a row to a cases view, and the case that runs for it. The first stay's case ID is the row key, later ones `key~1`, `key~2` and so on. | [Runs and reads](runs-and-reads.md#stays) |
| **step** | A part of the body, written with `@wf.step` and called with `ctx.step`, whose result is fixed once it is sealed. | [Acceptance and seals](acceptance-and-seals.md#steps) |
| **timer** | A key that becomes present at a deadline. | [Time](time.md#timers-are-reads) |
| **uncertain** | An effect whose attempt may have written and has no answer. Sent again only inside its idempotency window. | [Effects](effects.md#the-idempotency-window) |
| **undo** | The action that reverses a confirmed effect, named with `undo=`, or the effect that sends it. | [Undo](undo.md) |
| **unknown** | The state of an effect that may have written when the engine cannot tell and cannot safely try again. Final. An operator reconciles it. | [Effects](effects.md#failed-versus-unknown) |
| **update** | Maintaining the same action and business key with other args. Done through the action's `update=`, or by undoing the old args and doing the new. | [Undo](undo.md#updating-a-maintained-effect) |
| **valid** | A run all of whose recorded values still match the current values. | [Runs and reads](runs-and-reads.md#run-statuses) |
| **version** | One effect among several with the same action and business key but different arguments. | [Effects](effects.md#business-keys-versions-and-conflicts) |
| **withdrawn** | Omitted by an accepted run, so the case no longer owns it. Free if the effect was never sent. A sent maintained effect is then undone, and a sent committed one stays. | [Ownership](ownership.md#withdrawn-held-orphaned) |
| **workflow** | A body and its declarations, created with `Workflow(...)`: the Python object for a materialized agent. Each instance is a case. | [Runs and reads](runs-and-reads.md#cases) |
