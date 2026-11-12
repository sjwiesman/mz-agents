# Ownership

This page explains what a case owns, what happens to an effect when a later run stops declaring it, and the levels of commitment that decide what may commit for a case and when its work may be undone. It is for workflow authors who want to know when a dropped refund is withdrawn, kept or reversed.

## The question ownership answers

Run 3 of a ticket declares a refund. Run 4, after a chargeback, returns `reply_only` and does not declare it. Should the refund be cancelled, or reversed if it was already paid?

It depends on run 4. If run 4 is a considered answer, yes. If run 4 is pending on a model call, or failed on a missing row, or was rolled back a moment later because the chargeback was cleared, no. Reversing a refund on the word of a run that has not finished thinking would be wrong.

The rule: **only an accepted run withdraws what it omits.**

## What a case owns

Each case has a **base**: its newest accepted run (see [Acceptance and seals](acceptance-and-seals.md)). The **owning runs** of a case are the runs from its base to its latest run, both included. If no run was accepted yet, every run is an owning run.

A case **owns** every effect and child that an owning run declared, in its body or in a sealed step the run reaches.

```mermaid
flowchart LR
    subgraph owning["owning runs"]
        R4["run 4 (base)<br/>accepted, declares the refund"]
        R5["run 5<br/>pending, omits the refund"]
    end
    R3["run 3<br/>declares the refund"] --> R4 --> R5
    style R3 stroke-dasharray: 5 5
```

Here the case owns the refund because run 4 declared it, even though the latest run, run 5, omits it. Run 3 is older than the base and no longer counts.

## Withdrawn, held, orphaned

When the latest run omits something an earlier owning run declared, the outcome depends on the latest run:

| Latest run | What it declares | What earlier owning runs declared and it omits |
|---|---|---|
| done, valid, not yet accepted | may commit | **held**, until the run is accepted |
| done, valid, accepted | may commit | **withdrawn** |
| pending, valid | may commit | **held**. A pending run is never accepted |
| failed, or rolled back | **held** | **held** |

- **Withdrawn.** Once an accepted run omits an effect, the case no longer owns it. If the effect had not been sent, it never will be, at no cost. If it had been sent and confirmed, and no other case owns it, it is an orphan.
- **Held.** The case still owns the effect, but does not want it through a run that stands. A held effect is frozen. If it has not been sent, it is not sent. If it was confirmed, it is not undone.
- **Orphan.** An effect that was sent and that no case owns. The engine undoes an orphan with the undo its action declared. See [Undo](undo.md).

Effects are shared across cases by content (see [Effects](effects.md)). One case dropping an effect another case still owns orphans nothing.

### The chargeback, three ways

- **The refund is paid, then a chargeback arrives.** Run 7 reads the chargeback and returns `reply_only`. Until run 7 is accepted, the refund is held. Once it is accepted, the refund is withdrawn. It is confirmed and no case owns it, so it is an orphan, and the reversal runs.
- **The flag flips while the body waits on the reviewer.** The next run is pending at the approval again. It is never accepted, so whatever it omits is held. Nothing is undone.
- **A run is recorded after the value it read changed back.** It is recorded rolled back, is never accepted, and withdraws nothing.

### What this means for your code

A run that **returns** can be accepted, so it can withdraw. A run that **waits** holds. If your body changes its mind, return. A ticket that sees a chargeback and then awaits a model call to write an apology holds the refund, and keeps its reversal waiting, until that model call is answered and a run returns.

## Levels of commitment

Four levels say how far a case is committed. Each adds one condition to the one before, so a decided case stands, a case that stands is settled, and a settled case exists.

| Level | Condition | What it lets happen |
|---|---|---|
| **exists** | It is a root, or finished, or an owning run of an existing case declares it as a child. | The case runs. |
| **settled** | It is a root, or finished, or a child that the latest run of a parent that stands declares. | Its steps, iterations and choices may be sealed. |
| **stands** | It is settled, and its latest run neither failed nor is rolled back. | Its effects may be sent and retried. Its approval requests are shown to reviewers. Its runs may be accepted. |
| **decided** | It stands, and its latest run is its base: the latest run is accepted. | An undo of an effect it asked for may start. |

### Settled

For a root case, settled is the same as exists. It matters for children. A child that a parent's latest standing run declares is settled. A child declared only by an older run of a parent, or by a parent that is itself rolled back, runs but commits nothing and seals nothing until its parent settles it. See [Parents and children](parents-and-children.md).

### Stands

Standing is the bar for every commit. While a case stands:

- its effects that its latest run declares may pass the gate
- its approval requests are in the reviewer's queue
- its done runs may be accepted.

The moment the case stops standing, because a read changed or a run failed, all three stop. That is why the approval request leaves the reviewer's queue as soon as a chargeback appears: the run that asked is rolled back, so the case no longer stands.

A pending run stands. That matters: awaiting an effect's outcome is how a body waits for it, so an effect a pending run declares must be able to commit.

### Decided

Decided is the bar for undo, and nothing weaker is enough. An undo cannot be taken back. A pending run is one the case has not committed to: once it gets its answer, the next run may declare the effect again. So the engine waits.

The wait has a cost you should know about. A case that dropped the refund and then waits four hours on an approval that has nothing to do with the refund keeps the reversal waiting for those four hours. See [Undo](undo.md).

### Summary of what each level gates

```mermaid
flowchart TB
    E["exists<br/>the case runs"] --> S["settled<br/>steps may be sealed"]
    S --> St["stands<br/>effects commit, approvals shown, runs accepted"]
    St --> D["decided<br/>undo of what it dropped may start"]
```

## Holding has a cost

Holding is safe, and it is not free. A case that stays pending, failed or rolled back:

- keeps every effect it holds from being sent or undone
- keeps a contended business key contended (see [Effects](effects.md))
- keeps the undos of effects it dropped waiting.

A failed run holds until a later run succeeds. Fix the cause, or let the data that the failed run read change, and the case moves again.

## Next

Read [Effects](effects.md) for how an effect the case wants reaches the outside world.
