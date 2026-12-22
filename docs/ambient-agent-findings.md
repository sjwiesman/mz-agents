# Ambient agent findings

Three examples test an agent interface in which the model reads through lookups and acts only through a typed return value. All three run on the current engine with no runtime changes. The interface is a helper module, [`examples/agents/ambient.py`](../examples/agents/ambient.py), built on `ctx.loop` and `ctx.observe`.

All results come from scripted model replies. No live model has run these scenarios.

## Predictions and results

| Example | Prediction | Result |
| --- | --- | --- |
| [Fraud ring](../examples/agents/fraud_ring/app.py) | Breaks, because the model discovers which case it is working on | Works. The model judges pairs of claims and recursive SQL derives the case. |
| [Drug safety filing](../examples/agents/drug_safety/app.py) | Breaks, because a filing cannot be undone | Works, but the application has to build its own correction ledger. |
| [Storm rebooking](../examples/agents/storm/app.py) | Strains on fallback options and priority | Fallback works with today's `maintain`. Priority does not. |

## What the engine is missing

**A way to keep the last decision.** A workflow that returns without declaring a hold releases it. An agent that has no answer must therefore suspend. The examples do this by sleeping until the year 2100. It is correct, because a suspended run cannot authorize cleanup, but it should be a primitive. All three examples need it.

**Corrections to a commit.** The drug safety example spends most of its code here. It folds over an append-only sequence, numbers each submission and compares it with the last. Late answers need a reserved place in that sequence, or a later lock would renumber submissions that are already filed. A commit that accepts numbered corrections would replace the ledger, the loop and part of the SQL.

**Priority among claimants.** When several storm parties wait for one seat, arrival order does not decide the winner. Two probe runs with the same arrival order gave the seat to different parties.

**Reservations when supply falls.** Cutting a flight's seats to zero leaves every reservation in place and the balance negative. The storm example removes a cancelled itinerary from the options, which moves offers. Seats already committed stay consumed for good, because a committed allocation has no release.

**A supported path from one workflow's output to another's driver.** `over=` rejects a workflow output, so fraud and drug safety read `mw.workflow_outputs` and `mw.decision_status` through SQL views. Three hazards follow:

- The view can trail its inputs. The fraud finding repeats the evidence revision so that payment can check it.
- A live output is briefly absent while it is recomputed. The fraud holds read `decision_status.last_value` instead. Reading live outputs would release a whole ring each time one link was reconsidered.
- The SDK stops a final decision from reading a revisable output directly. It cannot see one that arrives through SQL.

**Room for urgent work.** A model call occupies its worker until it returns. With one worker, a 12 second call delayed the deadline filing until it finished. With two workers the filing went out while the call was still running. Enough slow calls would fill any fixed number of workers.

## Limits of the examples

- A ring takes the name of its smallest claim. If that claim leaves, the case closes and another opens under a new name.
- The storm has four parties and four flights. It shows the rules, not the behavior under load.
- An offer can improve while a party is considering it. The example has no notion of an offer that must stay fixed until it expires.
- Changing an agent's instructions while cases are open is untested.
