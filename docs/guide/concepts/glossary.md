# Glossary

Every term the mz-agents documentation uses, with a plain definition and a link to the page that explains it. Other pages use these words in exactly these senses.

| Term | Definition | Page |
|---|---|---|
| **accepted** | A run, or a step, iteration or choice of a run, that a second check made after its record found still valid. An acceptance is a stored row and is never undone. | [Acceptance and seals](acceptance-and-seals.md#acceptance) |
| **admitted** | The state of an effect the gate has let out, before its request is sent or answered. | [Effects](effects.md#the-life-of-an-effect) |
| **action** | A kind of external write, declared with `@action`: its business key, settle window, idempotency class, retry policy and undo. | [Effects](effects.md#actions-and-effects) |
| **askers** | The cases that ever declared an effect, and their parents to any depth. An orphan's undo waits until every asker that still exists is decided. | [Undo](undo.md#why-an-undo-waits) |
| **attempt** | One request the gate sends for an effect. Recorded before it is sent. | [Effects](effects.md#attempts) |
| **attempting** | The state of an effect whose request may be in flight. | [Effects](effects.md#the-life-of-an-effect) |
| **base** | The newest accepted run of a case. | [Acceptance and seals](acceptance-and-seals.md#acceptance) |
| **body** | The async function decorated with `@wf.run` that a run executes from the top. | [How it works](how-it-works.md) |
| **business key** | The argument fields an action names with `key=`, which identify the business object an effect acts on. The gate allows one write per action and business key. | [Effects](effects.md#business-keys-versions-and-conflicts) |
| **case** | One instance of a workflow, named by (workflow, case ID). The unit the engine schedules. | [Runs and reads](runs-and-reads.md#cases) |
| **case seal** | The acceptance of a run that asked to end its case. It finishes the case. | [Acceptance and seals](acceptance-and-seals.md#finishing-a-case) |
| **child** | A case declared by another case with `ctx.child`. | [Parents and children](parents-and-children.md) |
| **clean refusal** | A refusal of an effect whose earlier requests were all refused. Only a clean refusal can make an effect idle or `failed`. | [Effects](effects.md#refusals) |
| **compensated** | The state of a confirmed effect whose undo confirmed. Its business key is free. A case that did not ask for the undo declares the next issue in its place. | [Undo](undo.md) |
| **confirmed** | The state of an effect the target wrote. Final. | [Effects](effects.md#the-life-of-an-effect) |
| **conflict** | Two versions of one business key that cases want at once. Held for an operator under `on_conflict="hold"`. | [Effects](effects.md#business-keys-versions-and-conflicts) |
| **decided** | A case that stands and whose latest run is its base. The bar for an undo of what it asked for. | [Ownership](ownership.md#decided) |
| **decision** | An operator's choice for an `unknown` effect: `done`, `reissue` or `abandon`. Written once. | [Effects](effects.md#operator-decisions) |
| **declare** | To state, during a run, that the case wants an effect, a child or an answer. Nothing happens at that line. | [Runs and reads](runs-and-reads.md#declarations) |
| **done** | A run whose body returned. | [Runs and reads](runs-and-reads.md#run-statuses) |
| **due** | A case that exists, is unfinished, and has no run or a rolled-back latest run. The engine runs it. | [Runs and reads](runs-and-reads.md#run-statuses) |
| **effect** | One declared external write: an action with particular arguments. Identified by its content, and shared by every case that declares it. | [Effects](effects.md) |
| **exists** | A case that is a root, is finished, or is declared as a child by an owning run of an existing case. | [Ownership](ownership.md#levels-of-certainty) |
| **failed** (effect) | The target refused, and no request for the effect wrote. Final. | [Effects](effects.md#failed-versus-unknown) |
| **failed** (run) | A run whose body raised an exception it did not catch. | [Runs and reads](runs-and-reads.md#run-statuses) |
| **finished** | A case whose base asked to end it. Nothing re-runs, and it owns what its sealed run declared, for good. | [Acceptance and seals](acceptance-and-seals.md#finishing-a-case) |
| **flap** | Data that changes and changes back. | [Reacting to change](reacting-to-change.md#flaps) |
| **gate** | The part of the engine that sends effects, once per business key. | [Effects](effects.md#the-gate) |
| **held** | A declaration the case still owns but does not want through a run that stands. Not sent if unsent, not undone if confirmed. | [Ownership](ownership.md#withdrawn-held-orphaned) |
| **idempotency key** | The effect ID, passed to the action body so the target can recognize a repeated request. | [Effects](effects.md#identity-by-content) |
| **idempotency window** | How long the gate may send an uncertain effect again with the same idempotency key. `Idempotent(ttl=)` sets it, and `NotIdempotent()` is a window of 0. | [Effects](effects.md#the-idempotency-window) |
| **idle** | The state of an effect known not to have written: unsent, or refused cleanly with attempts left. Holds no business key. | [Effects](effects.md#the-life-of-an-effect) |
| **issue** | A number in an effect's identity. Every `ctx.act` reads which issue of the effect its case uses. A reissue, or a declaration after the engine undid the effect, uses the next issue, which is a new effect ID. | [Effects](effects.md#an-undone-effect-declared-again) |
| **key** | The name of one value a body can read: a row field, an answer, a timer, an outcome. | [Runs and reads](runs-and-reads.md#keys-and-reads) |
| **live read** | A read of a case's latest run, outside every sealed scope, that the engine still checks. | [Reacting to change](reacting-to-change.md#validation-never-stops) |
| **lost response** | An attempt for which no answer reached the runtime. The effect is uncertain. | [Effects](effects.md#attempts) |
| **orphan** | An effect that was sent and that no case owns. Undone by its action's undo. | [Ownership](ownership.md#withdrawn-held-orphaned) |
| **owned** | Declared by an owning run of a case: a run from the case's base to its latest run. | [Ownership](ownership.md#what-a-case-owns) |
| **pending** | A run that awaited a key that is absent. | [Runs and reads](runs-and-reads.md#run-statuses) |
| **read** | The body looking up one key in its snapshot. Recorded with the value seen. | [Runs and reads](runs-and-reads.md#keys-and-reads) |
| **reissue** | Declaring a `failed` or `compensated` effect again under its next issue with `reissue=`, or sending an `unknown` effect again on an operator's decision. | [Effects](effects.md#reissue) |
| **rolled back** | A run some of whose recorded values have changed. Nothing is reversed: the case runs again. | [Runs and reads](runs-and-reads.md#run-statuses) |
| **root** | A case that comes from a view row, `client.start` or the engine, not from a parent. | [Runs and reads](runs-and-reads.md#cases) |
| **run** | One execution of a case's body, from the first line, against one snapshot. | [Runs and reads](runs-and-reads.md#runs) |
| **saga** | A workflow that unwinds its own confirmed effects with `ctx.undo()` when a later one fails. | [Undo](undo.md#sagas-ctxundo) |
| **sealed** | A step, iteration or choice whose result is fixed by an acceptance. Later runs read the result instead of executing it. | [Acceptance and seals](acceptance-and-seals.md#steps) |
| **settle window** | How long an effect must stay declared before the gate sends it, set with `settle=`. Unrelated to "settled". | [Reacting to change](reacting-to-change.md#the-settle-window) |
| **settled** | A case that is a root, is finished, or is a child declared by the latest run of a parent that stands. Its steps may be sealed. | [Ownership](ownership.md#settled) |
| **snapshot** | The values of every key a run reads, all at one instant. | [Runs and reads](runs-and-reads.md#the-snapshot) |
| **stands** | A settled case whose latest run neither failed nor is rolled back. Its effects may be admitted and its runs may be accepted. | [Ownership](ownership.md#stands) |
| **step** | A part of the body, written with `@wf.step` and called with `ctx.step`, whose result is fixed once it is sealed. | [Acceptance and seals](acceptance-and-seals.md#steps) |
| **timer** | A key that becomes present at a deadline. | [Time](time.md#timers-are-reads) |
| **uncertain** | An effect whose attempt may have written and has no answer. Sent again only inside its idempotency window. | [Effects](effects.md#the-idempotency-window) |
| **undo** | The action that reverses a confirmed effect, named with `undo=`, or the effect that sends it. | [Undo](undo.md) |
| **unknown** | The state of an effect that may have written when the engine cannot tell and cannot safely try again. Final. An operator decides. | [Effects](effects.md#failed-versus-unknown) |
| **valid** | A run all of whose recorded values still match the current values. | [Runs and reads](runs-and-reads.md#run-statuses) |
| **version** | One effect among several with the same action and business key but different arguments. | [Effects](effects.md#business-keys-versions-and-conflicts) |
| **withdrawn** | Omitted by an accepted run, so the case no longer owns it. Free if the effect was never sent. | [Ownership](ownership.md#withdrawn-held-orphaned) |
| **workflow** | A body and its declarations, created with `Workflow(...)`. | [Runs and reads](runs-and-reads.md#cases) |
