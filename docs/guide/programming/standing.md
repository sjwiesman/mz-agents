# Keeping and retracting a decision

This page shows how a body reads what its case last decided, keeps it, and guards taking it back. It is for anyone whose case should sometimes decide nothing, or whose effects should not be undone without a person or a rule agreeing.

A body is a function of what it reads. Usually that is enough: the body decides again from current data, and the engine brings its effects in line. Two situations need more. A run may have no decision to make, because a model did not finish or an input is missing. And a run may be about to take something back that should not go without a second look. Both need the body to know what **stands**: what the case's last finished run returned and declared.

## What stands

```python
standing = ctx.standing()
standing.output            # what the newest done run returned, as JSON
standing.effects           # the effects it declared in the body
standing.of(hold)          # those of one action
```

Each effect has its `action`, `args`, `mode` ("maintain" or "commit"), and `state`. `state` is `None` until the effect has a final state, and `effect.happened` is true once it is confirmed. Once an effect has a state, `args` are the args it was sent with.

A case with no done run yet has nothing standing: `output` is `None` and `effects` is empty. Effects declared in a step or an iteration belong to that scope and are not listed.

## Decide nothing

```python
if not ready:
    return ctx.keep().output
```

`ctx.keep()` declares every standing effect again, exactly as it was declared, and returns what stands. A run that returns `ctx.keep().output` changes nothing: the same effects, the same outcome. The case stays live and is not marked failed.

Compare the alternatives. A run that returns without declaring withdraws everything the case maintained. A run that raises fails, which freezes the case's effects and marks it failed until something it read changes.

Deep in the code, where there is nothing to return from, raise instead:

```python
raise NoDecision("the feed is stale")
```

A body that lets a `NoDecision` escape ends as if it had returned `ctx.keep().output`: the run is done, not failed, and a warning is logged. It may be raised in a step or an iteration, which then does not seal. It is an ordinary exception, so code above it may catch it and decide something else. In a check or an undo there is no decision to keep, and it fails the run.

`run_agent` raises one, `AgentTurnLimitError`, when a model reaches `max_turns`. See [Giving a model tools](agents.md#when-the-model-does-not-finish).

`ctx.keep` raises `UsageError` inside a step or an iteration: what stands is the body's.

## Guard a retraction

A run that omits a maintained effect retracts it: once the run is accepted, the engine undoes the effect. `ctx.retracting()` lists the standing maintained effects the run has not declared. Call it after declaring what the run wants.

```python
if account.risky:
    ctx.maintain(freeze, Freeze(account_id=ctx.key, why="risky"))
dropped = [e for e in ctx.retracting() if e.happened]
if dropped:
    decision = await ctx.approval("thaw", show=[e.args for e in dropped], queue="risk")
    if decision.outcome != "approved":
        ctx.keep(dropped)
```

- **While the body waits on an answer, nothing is taken back.** A run pending on an approval, an observation or a rule holds what earlier runs declared, so such a wait before the body returns guards the retraction. A wait for time alone does not: a run that only sleeps is accepted as the decision, and withdraws what it has not declared. Declare before a sleep, or `ctx.keep()` what stands before it, when a release must be asked for.
- **`ctx.keep(dropped)` keeps those effects** and lets the run go on with the rest of its decision.
- **Nothing here is required.** A body that never calls `retracting` has its omitted effects undone, as always.
- **An effect that has not happened needs no guard.** Withdrawing it takes nothing back. Filter on `happened`.
- An effect counts as declared when the run declares its action and business key, with any args. A change of args is an update, not a retraction.

For a model's effects, `Maintain(action, ..., retract=Approval("ap"))` does this for one entry. See [Giving a model tools](agents.md#guard-taking-an-effect-back).

## Act on outcomes without waiting

The handle `ctx.maintain` and `ctx.commit` return says whether its effect happened, without waiting for it:

```python
booking = ctx.maintain(book_hotel, Hotel(trip_id=ctx.key, hotel_id=choice))
if booking.confirmed:
    ctx.commit(send_confirmation, ...)
return choice
```

`confirmed` is true once the effect is confirmed, `settled` once it has any final state, and `state` names it. Each is a read, so the body runs again when the effect settles.

Prefer this to `await booking` whenever the effect may take another's place. A run that awaits is pending, and a pending run holds what earlier runs declared. A booking that replaces an earlier one under the same business key then waits for the earlier one to be undone, which waits for the run to finish, which waits for the booking. Reading `confirmed` lets the run finish: the engine undoes the old booking, sends the new one, and the body runs again when it confirms.

## Failing closed

A run that fails leaves standing what the case last decided: a revocation the failed run would have made is not made. That is the safe default for most effects, and it is no flag. When a failure should withdraw instead, write it in the body: read with `rows.get` or `rows.until(timeout=)`, which return `None` instead of waiting or failing, catch what the body can handle, and return without declaring what should go.

```python
grant = ctx.rows(entitlements).get(ctx.key)
if grant is None or not grant.active:
    return "revoked"            # a done run that omits the access: the engine undoes it
ctx.maintain(give_access, Access(user=ctx.key, plan=grant.plan))
return "granted"
```

A row that does not validate still fails the run before the body runs, and is listed by `case_results` and by `mz-workflows why`.

## What reading it costs

`ctx.standing()` is a read like any other, and the body re-runs when what it read changes. A run that decides something new changes what stands, so it runs once more, replays its recorded answers, decides the same, and settles. The same happens when an effect it declared confirms. Call `standing`, `retracting` and `keep` where you need them, not on every run.

## Related

- [Choosing maintain or commit](maintain-or-commit.md)
- [Ownership](../concepts/ownership.md), for what a pending, done or failed run does to earlier effects
- [Asking people](approvals.md)
- [Reference: `ctx.standing`](../reference/ctx.md)
