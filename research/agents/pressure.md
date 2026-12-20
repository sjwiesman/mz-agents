# What should an agent do when its best plan is wrong?

December 20, 2026 · Follow-up to the [ambient agent study](../../docs/plans/2026-12-20-ambient-agents.md) · [Open the interactive replay](replay.html)

**Try scenario 26 with one urgent service.** Three responders have seven time slots. Four incident teams compete. A local bidding policy earns 22 points. A globally feasible selection earns 172. Both schedules are legal. The expensive mistake is starting work that looks useful right now.

The billing team has to finish G before starting H. It gets G done, but then two other teams occupy the database and network responders at slot 3, the only remaining start time for H. Billing loses 150 points. The crucial decision happened in slot 2, when the scheduler should have kept those responders available.

This changes what I want from the harness. A specialist should be able to return **several acceptable ways to finish**, with the evidence and resources each requires. That gives the application options when a prerequisite disappears, another case needs the same capacity or the status of an earlier operation is unknown.

## Why these problems?

Three difficulties show up outside agent frameworks.

* [GitHub's incident analysis](https://github.blog/news-insights/company-news/oct21-post-incident-analysis/) describes pausing specific writes and webhook delivery while restoring consistency, then draining a backlog. Which work needs to stop, and when can it resume?
* [Google Cloud's June 2025 incident report](https://status.cloud.google.com/incidents/ow5i3PPK96RduMcb1SsW) describes a restart surge overloading a shared dependency. A collection of locally sensible recovery actions can interfere with recovery.
* [PM-Bench](https://arxiv.org/abs/2607.12385) studies remembering to do something when a future cue arrives. [ProAgentBench](https://arxiv.org/abs/2602.04482) separates when to intervene from the content of the assistance. An agent can understand a message and still be an awful monitor.

These are motivations. All scenarios below are synthetic. The experiments use real model calls, a real DDIR program, exact small scheduling problems and abrupt exits of local worker processes. They do not recreate those incidents or benchmark the cited products.

## 1. Can an agent coordinate four simultaneous incidents?

[Problem generator, model calls and solver](dispatch.py) · [Team bidding](bids.py) · [Alternative schedules](menus.py)

Each team has an internal dependency graph. There is one database responder, one service responder and one network responder. A job occupies all required people for its full duration, cannot be interrupted, cannot begin before permission and must finish by its deadline. Some prerequisites earn no points. A partial checkout fallback excludes the full recovery path. Failing to start a job is allowed. The goal is maximum points for completed work.

| Team | Jobs | Dependency or alternative |
| --- | --- | --- |
| Checkout | A prepares, B restores, C provides partial service | A then B, or C |
| Dispatch | D repairs routing, E refreshes inventory, F restores order dispatch | Both D and E before F |
| Billing | G prepares the ledger, H restores billing | G before H |
| Messages | I restores email, J restores texts | Independent, but compete for responders |

This combines [job shop precedence and exclusivity](https://developers.google.com/optimization/scheduling/job_shop) with optional jobs and rewards. [R-ConstraintBench](https://arxiv.org/abs/2508.15204) is related work on separating feasibility from model performance. We check each proposed plan by intersecting intervals and verifying dependencies, permission windows and exclusions. An independent forward search enumerates feasible sets of starts, including idling, and caches the best suffix by time, completed work and running jobs.

### Getting more reasoning from the model helps

Ten fixed snapshots use seeds 0–9. A rejected or incomplete direct proposal earns zero. The repair arm returns specific validation errors once. In the advisory arms the same proposed times rank jobs, with a deterministic dispatcher admitting feasible starts, moving work earlier or later and filling available slots. It can choose an omitted job. If the model produces no plan it uses greedy priority.

| Controller | Feasible outputs / 10 | Total points / 747 |
| --- | ---: | ---: |
| Model assigns start times, reasoning off | 1 | 22 |
| Same, one attempt to repair invalid output | 3 | 91 |
| Model assigns start times, low reasoning effort and larger budget | 8 | 543 |
| Greedy immediate points | 10 | 402 |
| Model priorities, reasoning off | 10 | 612 |
| Model priorities, low reasoning effort | 10 | 673 |
| Independent local optima as priorities | 10 | 729 |
| Global dynamic program | 10 | 747 |

**I would revise a conclusion from the first pass.** The weak raw operator result is a poor basis for deciding how much control a model deserves. With a larger budget this model found several globally optimal schedules, and one of its invalid plans supplied priorities that recovered all 71 points on seed 2. The model can contribute even when its raw plan is unusable. Keep proposal, verification and execution separable. Reasoning effort and the output budget changed together, so this comparison does not isolate either effect.

The independent teams' preferred schedules conflicted on all ten snapshots. Treating their starts as priorities worked surprisingly well. On the next 100 seeds the same policy lost more value. The distinction between “please start around this time” and “take all these slots together or decline” belongs in the interface.

### Is a team’s best answer enough?

For each seed 10–109, run a standard and a paired urgent case. The latter raises one of B, F or H to 150 points. These are 200 generated evaluations of coordination algorithms. No additional model calls are used. The columns have different reward scales.

| How work is offered and selected | Standard total / 8,032 | Urgent total / 19,564 |
| --- | ---: | ---: |
| Immediate points | 4,170 | 6,631 |
| Rank work by each team's initial optimum | 7,046 | 16,201 |
| Replan locally every slot, idle first on ties | 3,921 | 8,496 |
| Same, bid the value lost by waiting | 3,768 | 9,361 |
| Replan locally, prefer early starts on ties | 6,902 | 16,202 |
| Same, bid the value lost by waiting | 7,066 | 16,442 |
| Select one exact bundle or skip per team | 4,674 | 15,376 |
| Choose from up to three bundles per team | 5,938 | 17,053 |
| Choose from up to eight bundles per team | 7,381 | 18,913 |
| Choose from every undominated bundle | 8,032 | 19,564 |
| Global dynamic program | 8,032 | 19,564 |

**Why more frequent replanning hurt.** When waiting has no cost to an individual team in isolation, the solver can repeatedly defer work. Several teams then need the same last slot. The early version minimizes the sum of start times among equally valuable plans with the same number of jobs. This simple tie-break helped more than the bid calculation. Neither prevents scenario 26.

**What the coordinator has to know.** A team enumerates feasible local schedules, discards a schedule if another earns at least as much using a subset of its slots, and offers the rest. A bid needs a set of occupied responder slots, a payoff and a handle to the private plan. The coordinator chooses at most one bid per team with no overlapping slots. It can decline all bids. The fixture carries the plan too so we can check the result. This is a small [combinatorial auction](https://ijcai.org/proceedings/1999/0078.pdf), with trusted scores and no strategic bidders.

**Why the exact match is expected.** Here teams interact only through shared slots. Rewards add and dependencies stay within teams. Any legal global solution decomposes into local schedules. Replacing a dominated schedule can only free slots. The full menus therefore retain an optimum. The two implementations check each other. The interesting result is what survives truncation. Eight alternatives reached 96.7% of total urgent value but matched the optimum on only 51 of 100 urgent cases. Ranking by local payoff alone can suppress the one alternative another team needs.

Across the 100 standard cases, all four teams together offered an average of 52.08 undominated bundles, at most 119. The urgent change preserves these counts in this fixture. Enumeration is exponential. The approach needs bounds, timeouts and explicit cross-team constraints before application to larger workloads. A team cannot independently price a downstream effect that only another team sees. The code rejects cross-team prerequisites.

## 2. Can anyone work after losing two acknowledgements?

[Contingency planner](uncertain.py) · [Process crash harness](crash.py)

At the first common eligible time, A and G both leave the dispatcher. Both acknowledgements go missing. Authority for further attempts disappears. A new, urgent network job K arrives. At this point there are four possible histories. Neither, only A, only G or both may have started. Each accepted job starts at the original dispatch time and lasts two slots in this model. The dispatcher cannot observe the actual outcome until a fixed time.

The planner searches for a **common prefix** of work legal under every history. For each candidate prefix it solves the best remaining plan separately in each history after confirmation. It maximizes the sum of the four scores, weighting them equally. This is a small two-stage planning experiment. It assumes known durations and reply time. It only guarantees feasibility within these modeled outcomes.

| Delay in slots | Unsafe cases if both assumed successful / 40 | Freeze new work | Common prefix | Immediate knowledge |
| --- | ---: | ---: | ---: | ---: |
| 1 | 0 | 2,295 | 2,528 | 2,564 |
| 2 | 0 | 1,562 | 2,398 | 2,564 |
| 3 | 13 | 866 | 2,184 | 2,564 |
| 4 | 23 | 572 | 2,040 | 2,564 |

Ten incident sets times four possible outcomes per delay. “Unsafe” counts plans with at least one illegal start before confirmation. The optimistic policy appears safe until the earliest dependent jobs become available. At delay three the common prefix preserves 85.2% of the immediate-information score. Freezing everything preserves 33.8%. This is aggregate value. It does not imply every possible outcome improves.

**Follow seed 4 in the replay.** Three slots pass before the provider answers. In every history, start K at 0, D at 1 and E at 2. The rest changes with the receipt.

| Provider confirms | New starts from slot 3 | Finish score | Freeze score |
| --- | --- | ---: | ---: |
| Neither | F at 3, J at 4 | 43 | 8 |
| A | F at 4, B at 5 | 56 | 29 |
| G | F at 3, H and J at 4 | 70 | 35 |
| A and G | F at 3, H at 4, B at 5 | 83 | 56 |

This is stronger than taking the intersection of ideal plans calculated with hindsight. We explicitly optimize choices that must be made **before** learning the answer. A job that is absent from an ideal full-information plan can still be the best use of a responder under uncertainty.

### Actually stop the worker

The crash probe uses separate SQLite files for the worker's journal and the simulated provider. A child process exits abruptly after preparation, arming, queuing, application of effects, one receipt or both receipts. The first two cuts admit one outcome. The other four each admit four. That gives 18 actual child exits. Recovery branches from the same disk images with permission still present or revoked, two operations each, yielding 72 operation cases per policy and contract.

| Provider contract | Retry whenever permitted, duplicates / unresolved | Freeze all ambiguous sends, duplicates / unresolved | Use provider contract, duplicates / unresolved |
| --- | ---: | ---: | ---: |
| Authoritative lookup including pending and terminal absence | 10 / 22 | 0 / 44 | 0 / 0 |
| Idempotency key retained, no lookup | 0 / 26 | 0 / 44 | 0 / 26 |
| Key forgotten, no lookup | 10 / 22 | 0 / 44 | 0 / 44 |
| No deduplication or lookup | 10 / 22 | 0 / 44 | 0 / 44 |

A late queued effect becomes visible after the first recovery attempt. An authoritative adapter can look again. With only deduplication, replay can create a new effect if the original never arrived. A withdrawn permission forbids that gamble even when the key is valid. A retained key can prevent duplication while still leaving the worker without a final answer.

The four queued crash images also drive the seed 4 planner. On restart the actor sees two unknown operations. It records the same binding prefix in SQLite before revealing the replies, then chooses the suffix using the recorded outcomes. Other jobs are simulated locally. A and G have one stable ID each in isolated databases. This tests process exit, not host failure, journal corruption or a second crash during recovery.

Real adapters must say what a negative lookup proves, how long a key lasts, whether pending calls are covered and whether the payload is immutable. [Stripe's API v1 documentation](https://docs.stripe.com/api/idempotent_requests) describes key expiration and payload matching. [AWS's discussion of retries](https://aws.amazon.com/builders-library/making-retries-safe-with-idempotent-APIs/) covers late requests and intent. The experiment uses neither service. The installed DDIR runtime still [stops on ambiguous delivery](../../docs/protocol.md). These experiments do not change that guarantee.


## 3. Would you approve this alert?

[Instructions and direct interpreter](policies.py) · [Distinguishing examples](witness.py) · [DDIR program](watch.ddp) · [Executable comparison](watch.py)

Consider “Alert on the second straight public outage sample, once per outage. Count muted samples, and if due while muted wait until unmuted if still down.” The three independent model calls all chose **once ever**. A demonstration of just one outage would make that look right.

| Minute | 1 | 2 | 3 | 4 | 5 |
| --- | --- | --- | --- | --- | --- |
| Observation | Down | Down | Healthy | Down | Down |
| Proposed | Wait | Page | Wait | Wait | Wait |
| Intended | Wait | Page | Wait | Wait | **Page** |

A useful approval prompt is “After recovery, should a second outage page you again?” The harness can find this example without knowing the answer.

### What we asked the model

The language has 36 rules. Choose public incidents or any incident, a threshold of one to three consecutive qualifying checks, one page in total or one per episode, and the meaning of muted periods. A muted failure can reset the streak, defer an alert while the incident continues, or discard the episode if due while muted. Four symbols cover healthy, internal failure, public failure and muted public failure.

* **Interpret once.** Three separate calls on each of 12 expressible instructions and four unsupported or unclear ones. The model got 30 of 36 supported interpretations right. The same two errors occurred in all three rounds. It proposed a supported rule for an unsupported instruction in five of 12 attempts. A schema can make an incorrect approximation look executable.
* **Reconsider every minute.** Six fixed seven-check histories, 42 calls with the history so far and earlier actual pages. Only one complete page sequence matched the reference. Two proposed pages were during mute. We score raw proposals. An independent send guard could suppress those pages but would not recover missing ones.
* **Run the interpreted rule.** The first round produced five matching sequences on those six histories. On the 21,844 possible nonempty histories up through length seven, the two bad rules disagreed with their intended rules on 864 and 11,028 histories respectively. These counts describe a finite test space, not an expected frequency in production.

### Review behavior before installing it

Each rule compiles into a small finite state machine. Compare two rules by traversing pairs of states breadth first. The first differing output gives a shortest separating history. If traversal exhausts all reachable pairs, the behaviors are identical for any history over the four symbols. Two of the 630 rule pairs are equivalent. In both, the first qualifying check is enough and the watch ends after the first page. A reset and a deferral during mute have identical observable behavior in that setting.

For a proposed rule, generate examples against **all** alternative rules, then greedily pick examples that eliminate the most remaining alternatives. This requires one to four examples per rule, averaging 2.72. It caught both unanimous errors when a reference label supplied the expected pages. The longest shortest example needed seven ticks. [Interactive synthesis of temporal specifications](https://2020.splashcon.org/details/splash-2020-oopsla/77/Interactive-Synthesis-of-Temporal-Specifications-from-Examples-and-Natural-Language) is relevant prior work. We have not measured whether actual operators understand the examples. A user must be able to reject the entire language. No set of examples inside this vocabulary can prove that it captured an intention outside it.

**Run what you reviewed.** The same transition table drives the standalone DDIR dataflow. A trusted binding and positive grant authorize an immutable watch lifetime. A broken grant or ambiguous reading retires the ID. The probe compared 36 rules on 17 shared histories, 612 watch lifetimes, against a separately written imperative interpreter. All 383 local page decisions including an extra boundary case matched. The probe also restores an old ID, revokes a grant on the exact qualifying sample and submits conflicting readings. It assumes an ordered input sample for each check. A silent source does not count as a healthy check or advance a wall clock. Posting a real page requires a separate send check.

## 4. Consequences for the harness

I would give developers three composable return values. The names below are sketches. They describe the distinctions we tested, not new installed SDK types.

| Type | What it carries | Who decides |
| --- | --- | --- |
| A proposed watch | An immutable rule, supported vocabulary, scope, examples and version | A model proposes. A person or trusted policy accepts the exact interpretation. A maintained computation runs it. |
| Alternative plans | Each option's evidence basis, interval claims, prerequisites and typed result | A specialist supplies feasible options. The application values them. A coordinator picks a compatible set. |
| An operation outcome | Confirmed effect, definitive absence or unresolved operation with its original reference | A provider adapter states what it knows. The workflow can keep doing work that is valid across the remaining possibilities. |

A useful lower-level operation would be “show me a situation where these two proposals behave differently.” It helps a person assess a standing instruction, a developer compare agents or a reviewer check what changed in a new policy. The finite rule experiment shows a case where it can be exact. With arbitrary Python or an unbounded tool environment it would have to report the limits of the search.

In the case workflow, try ordinary typed computations first.

```python
# Sketch. Every option has a private execution handle and public resource claims.
alternatives = await ctx.compute(recovery_options, incident)
selected = ctx.rows(allocation).get(incident.id)
if selected is None or not alternatives.covers(selected):
    return awaiting_capacity(incident)

match await execute_selected(ctx, selected):
    case Confirmed(receipt):
        return complete(receipt)
    case DefinitivelyAbsent(reason):
        return reconsider(reason)
    case Unknown(reference, footprint):
        return reconcile(reference, footprint)
```

One implementation would give the planning view its own owner, keyed by a contention domain such as a responder pool. Selection carries the exact versions of the options it used. Recheck them as a unit before irreversible action. The reconciliation record must outlive withdrawal of the originating workflow. If the known footprint is incomplete, broaden the pause. The two-unknown experiment branches four ways. Enumerating every possibility for dozens of sends would be impractical.

**Implication for loops.** Keep a simple bounded loop for asking more questions. Put the long-lived state in the watch, the competing claims and the operation journal. A specialist can be a typed model call, an investigator, a planner or a pure Python function. Any of them should be able to propose alternatives. A second agent loop is unnecessary to wait for another team or to remember that an uncertain action may already have succeeded.

## Replay

Open [replay.html](replay.html) locally in a browser. It works offline. The first view has 100 paired cases, eight policies and a global comparison. The second has the four provider outcomes and four delays for seed 4. The chart uses fixed job durations and resource requirements. The [generator](explore.py) computes the data from the same checked plans.

The commands below use saved model outputs. The automated suite includes the earlier prototypes, checks the complete explorer data against regenerated results, and runs abrupt exits in disposable local directories. Build the [vendored DDIR server](../../vendor/README.md) for the watch and the full suite. The other modules need neither the server nor Materialize.

```sh
uv run --isolated --locked python -m research.agents.dispatch
uv run --isolated --locked python -m research.agents.dispatch --deliberate
uv run --isolated --locked python -m research.agents.bids
uv run --isolated --locked python -m research.agents.menus
uv run --isolated --locked python -m research.agents.uncertain
uv run --isolated --locked python -m research.agents.crash
uv run --isolated --locked python -m research.agents.policies
uv run --isolated --locked python -m research.agents.witness
uv run --isolated --locked python -m research.agents.watch
uv run --isolated --locked python -m research.agents.explore
uv run --isolated --locked pytest -q research/agents
```

| Recording | Complete responses | Input tokens recorded | Output tokens recorded |
| --- | ---: | ---: | ---: |
| [Monitoring](policies.json) | 90 | 26,446 | 2,066 |
| [Schedule and repair](schedules.json) | 19 | 15,633 | 1,136 |
| [Larger budget](deliberate.json) | 9 | 7,173 | 18,550 |

All 118 completed responses report `gpt-5.4-mini-2026-03-17`. The first two recordings use reasoning off and a 160-token output limit. The larger budget uses low reasoning effort and 4,096 output tokens. The low-effort run on seed 5 produced no complete structured answer. Its recording marks the observed failure explicitly with unknown usage. A separate medium-effort pilot also returned no complete answer and is outside the comparison. These totals cover recorded usage only. Exact matching replays the same answers. To collect a paid replicate, use a new tape filename with `--live --tape` and the [environment options](README.md#replay-and-limits).

The scoring functions, model and problems are fixed within these comparisons. The three monitoring draws repeat the same prompt without a seed guarantee. The ten scheduling prompts use one sample per condition. We developed alternative coordinators after seeing earlier failures. The 200-case sweep stresses one family of problems, not general coordination ability. No installed SDK or engine behavior changes in this study.
