# Evidence review: positioning, performance and cost

Scope: `docs/papers/mz-agents.md` (the paper), checked against `README.md`, `comparisons/`, `scripts/baseline.py` and the nine baseline files in `docs/reviews/2026-11-09-kernel-and-api/`. Read only. Nothing was run.

Line numbers are for the working tree on 2026-11-11. "Paper" means `docs/papers/mz-agents.md`.

## Verdict

The paper's Section 7 table matches `baseline-phase17-3.json` to the digit, and the paper is candid about several limits (one runtime, re-execution from the top, the S6 loop). Four problems remain.

1. The paper has no evaluation. Its positioning claim, made in the last sentence, rests on a comparison the paper never cites, in which two of three competitors were never executed and the CDC path that defines the claim was never exercised.
2. Three of the five numbers in the cost table are the favorable end of a measured spread, or a favorable substitute for a number that was measured and is 4 to 6 times worse.
3. The costs a production team would ask about first (availability, memory, throughput, deploy outage) are either outside Section 7 or not measured.
4. The class the system is named for, agents, is the class Section 7 says it is not for.

Findings are ranked: unsupported first, then overclaimed, unclear, minor.

## Does each claimed workload class have a scenario behind it?

| Claimed strength (source) | Scenario | Actually shown | Gap |
|---|---|---|---|
| Decisions that track other systems' data (README 33 to 36, paper Section 9) | S2, S3 | Behavior asserted in `Simulation` | The data arrives by direct `INSERT` into Materialize tables (`src/mz_agents/testing.py:658`, `CREATE TABLE`). No `CREATE SOURCE` exists in `src`, `tests` or `examples`. CDC, the mechanism the claim depends on, is never run and its latency never measured (`comparisons/mz_agents/NOTES.md:40`). |
| Effects that must not repeat (README 37 to 41) | S1, S4, S7 | Asserted in `Simulation` with scripted actions | Sound for mz-agents. The comparison overstates the competitors' weakness (F6). |
| Code change under waiting cases with a preview (README 42 to 44) | S8 | Plan asserted at 20 cases, apply at 8 | Named "1,000 waiting". Never run at 1,000 (F5). |
| Cheap waiting (README 45 to 46) | S1, S3 | 4,053 bytes of COPY text per case | Stored bytes were 17 to 27 KB when measured. Memory was never measured (F2). |

| Workload it is bad at | Named in paper? |
|---|---|
| Long sequential loops | Yes, Section 7, plainly. Range understated (F3). |
| Interactive chat | Yes, one clause at the end of a Section 7 paragraph. Contradicts the abstract's framing (F8). |
| Anything needing availability | Only in Section 6.1 and 6.3. Absent from Section 7, abstract and conclusion (F7). |
| High fan-out on a shared key | Named, not measured (F14). |
| Long conversations (quadratic seal storage) | No. Only in `comparisons/mz_agents/NOTES.md:64` (F17). |
| Small deployments | One sentence, no sizing (F15). |

## Unsupported

### F1. The conclusion's positioning claim has no evaluation behind it in the paper

- **Severity:** unsupported
- **Text:** Section 9, line 724: "The result is a system whose behavior in any situation is a query against a view, and which is best suited to decisions that must track data other systems write and effects that must not repeat." Also the abstract, line 5: "We describe the kernel, the programming model, the engine SQL, the runtime, the guarantees and their assumptions, and measured costs." And contribution 6, line 32: "what it measurably costs".
- **Evidence:** The paper has no evaluation section. `grep -i "restate\|dbos\|comparison"` over the paper returns nothing. Restate and DBOS, the two systems the README says do better on footprint, latency and loops, are not mentioned or cited. Section 8 discusses only Temporal and Azure Durable Functions. "Best suited" is a comparative claim, and the only comparison in the repository is `comparisons/COMPARISON.md`, which the paper does not reference. That comparison in turn states (lines 9 to 12) that Restate and DBOS were "import-checked and lint-clean" and "not run", and Temporal was run on S1 to S7 only. All scores are self-assigned by the mz-agents author on a scale where only 1 and 5 are defined (line 16).
- **Rewrite:** Add a Section 7.0 "Evaluation" that says what was done and what was not: "We wrote eight scenarios in Temporal, Restate, DBOS and mz-agents (`comparisons/`). The mz-agents versions run against the real engine with scripted services. The Temporal versions of S1 to S7 ran on its dev and test servers. The Restate and DBOS versions were type-checked but not executed. Difficulty scores are the authors' judgment and were not reviewed by users of the other systems." Then change the last sentence of Section 9 to: "On the eight scenarios we wrote, it needed the least code where the trigger is a change in another system's data (S2, S3) or a code change under waiting cases (S8), and it was the slowest on sequential loops (S6). We have not measured it against a CDC source, at more than 1,000 cases, or beside a running Restate or DBOS."

### F2. "About 4 KB" per waiting case replaces a measured figure of 17 to 27 KB

- **Severity:** unsupported
- **Text:** Section 7 table, line 692: "Storage per case waiting on an approval | about 4 KB of table text". Repeated in `comparisons/COMPARISON.md:84` ("about 4 KB of table text measured over 1,000 waiting cases") and sold in `README.md:45` as "Cheap waiting. A waiting case is a few rows".
- **Evidence:** `scripts/baseline.py:195` reports stored bytes from `mz_storage_usage` and falls back to COPY text size only when no collection arrives. The file the paper cites, `baseline-phase17-3.json`, records the method as "No mz_storage_usage collection arrived within 0.0 minutes", so the run was started with `--storage-wait-minutes 0` and skipped the real measurement. The seven earlier runs that did wait measured stored bytes per waiting case of 17,959 (`baseline.json`), 22,083 (phase 12), 26,975 (phase 15), 24,527 (16-1), 26,366 (16-2), 17,320 (16-3) and 19,562 (17-1). Logical size in the same runs was about 4,050. So durable storage is 4 to 6.5 times the quoted figure. Neither number includes the memory of the arrangements behind 55 views, which is what a Materialize cluster is sized and billed by. Memory was never measured: `grep -n "memory\|replica"` over the paper finds no cost figure.
- **Rewrite:** "Storage per case waiting on an approval | about 4 KB as COPY text. 17 to 27 KB as stored by Materialize (`mz_storage_usage`, seven runs, before compaction settles). Index memory per waiting case: not measured." Add to the Footprint paragraph: "We have not measured cluster memory. It is the number that sizes a deployment."

### F3. "A replaying framework's seconds" was never measured, and the S6 range hides the worst and best runs

- **Severity:** unsupported
- **Text:** Section 7, line 698: "S6 at 200 pages takes 95 to 100 s, against a replaying framework's seconds." Same in `README.md:55` and `COMPARISON.md:59`.
- **Evidence:** No baseline file, NOTES file or test records a wall time for S6 on Temporal, Restate or DBOS. Restate and DBOS were never run (`COMPARISON.md:10` to 11). Temporal's S6 ran on the time-skipping test server (`comparisons/temporal/NOTES.md:7`), which is not a timing. On the mz-agents side, the three runs of the final phase gave 89.7 s (17-1), 102.9 s (17-2) and 99.4 s (17-3), and 16-3 gave 95.1 s. "95 to 100" excludes both the fastest and the slowest of the current code. The measurement is `max(runs.at) - min(runs.at)` (`baseline.py:66`), with a scripted tool that returns at once, so the whole 99 s is engine overhead and it excludes the final mail, its settle window and the case seal. The project's own target, 26.5 s, was set and missed (`comparisons/mz_agents/NOTES.md:70`, `docs/sql-deltas.md:527`). The paper says only "Getting under 30 s would mean...".
- **Rewrite:** "S6 at 200 pages took 90 to 103 s over four runs (one run each, same laptop), measured from the case's first recorded run to its last, with a stub tool that answers instantly. All of it is engine time. Our target was 26.5 s and we missed it by a factor of 3.4 to 3.9. We did not time the other frameworks. Each does one local write per page, so we expect seconds, but that is an expectation."

### F4. "0.3 to 0.4 s" per page has no method and does not fit the measurements

- **Severity:** unsupported
- **Text:** Section 7, line 698: "a page still costs a run, a result and a fresh read of `current`, about 0.3 to 0.4 s on the emulator".
- **Evidence:** No baseline field records it. The three documents disagree: the paper says 0.3 to 0.4, `COMPARISON.md:59` says 0.3 to 0.5, `comparisons/mz_agents/NOTES.md:70` says about 0.4. The measured total is 99.4 s over 200 pages, 0.497 s per page, and the measured mean hop over the first 50 pages is 0.498 s. With inline answering off, the hop was 0.711 s and S6 took 132.6 s (`baseline-phase16-2.json`, described in NOTES line 70 as "every call answered between runs"). If one page in five pays about 0.7 s, the other four must average about 0.45 s to reach 0.497. An inline page at 0.3 to 0.4 s would put the whole run at 76 to 92 s.
- **Rewrite:** "a page answered inline costs about 0.45 s (derived: 99.4 s over 200 pages, with one page in five paying the 0.7 s subscription hop)". Or record the per-page split in `baseline.py` and quote that.

### F5. S8 is titled "1,000 waiting" and was verified at 20

- **Severity:** unsupported
- **Text:** `comparisons/COMPARISON.md:27` and 67: "S8 code change, 1,000 waiting", scored 1 for mz-agents against 3 for each other framework. `comparisons/mz_agents/NOTES.md:82`: "For the scenario it reports 612 unchanged and 388 whose approval is withdrawn". Paper Section 5.9 describes the plan with no scale.
- **Evidence:** `tests/examples/test_comparisons.py:419` to 427: `test_plan_counts` runs `gold=8, standard=12`, 20 cases, and asserts `(20, 12, 8, 8)`. The apply tests run 4 gold, 4 standard and 2 done (line 337). 12 of 20 is 600 per 1,000, not 612, so the 612 and 388 figures are not a scaling of any run in the repository. The plan invokes the new endpoint once per moved case through the round loop, and apply re-runs every case. At 1,000 cases with `concurrency = 16` (`src/mz_agents/runtime/runtime.py:57`) neither duration is known. The baseline does stand up 1,000 waiting S1 cases (`baseline.py:149`) and does not time a rollout over them.
- **Rewrite:** In COMPARISON.md: "S8 code change under waiting cases (specified for 1,000, verified for 20)". In NOTES: delete "612 unchanged and 388", or produce it. Add a `rollout_plan_seconds` and `rollout_apply_seconds` field to `baseline.py` over its existing 1,000 waiting cases and put both in the Section 7 table.

## Overclaimed

### F6. The comparison is scored on ground chosen for mz-agents, and the paper's one-line summary inherits it

- **Severity:** overclaimed
- **Text:** `COMPARISON.md:28`: "Sum | 22 | 18 | 17 | **11**". Line 3: "Each implementation was written to be idiomatic production code and scored honestly." Line 99: "Temporal, Restate and DBOS each send at least once... no framework feature closes that window."
- **Evidence:** Five separate tilts.
  1. **The CDC pipeline is free for one side only.** `comparisons/README.md:17` forbids "CDC consumers" for the others. Line 26 grants mz-agents "relations Materialize ingests by CDC". S2 and S3 then score the others 4 and 3 for polling. S2 plus S3 account for 4 to 5 of the 6 to 11 point gap. The cost mz-agents pays for that capability (a Materialize cluster and a CDC pipeline per source) is moved to a "Running it" table that is "not in the scenario sum" (line 114). A reader who adds the availability row (1, 2, 2, 5) to the sum gets 23, 20, 19, 16, and footprint and latency are not scored at all.
  2. **The scenarios were the design target.** `comparisons/mz_agents/NOTES.md:15` to 25 shows mz-agents scored 20 on these scenarios before its API was rewritten and 11 after. The other frameworks were not given a second pass. The eight scenarios are a training set, not a test set.
  3. **Three of eight scenarios (S2, S3, S8) are the README's three headline strengths.** One scenario (S6) probes a weakness, and none probes availability, throughput, a hot request path or a multi-region deploy.
  4. **Line counts are not like for like.** Temporal's counts "include comments and docstrings. The others exclude them" (line 45). mz-agents' S2 is 23 lines because the views, actions, templates and helpers sit in S1 (82 lines) and `endpoint.py` (31). The bold "23 against 127 to 165" is partly bookkeeping.
  5. **The email claim is wrong for Temporal.** An activity with `RetryPolicy(maximum_attempts=1)` is attempted at most once and surfaces a timeout to the workflow, which is the same contract mz-agents calls a differentiator. The choice exists there. It is a default, not a missing feature.
- **Rewrite:** Replace the Sum row with two rows, "Authoring (S1 to S8)" and "Authoring plus running (availability, footprint, latency)", scoring footprint and latency on the same scale. Under the table add: "S2, S3 and S8 were chosen because they are what mz-agents was built for. The mz-agents API was revised against these scenarios (20 before, 11 after). The other implementations were written once. mz-agents is given a CDC pipeline the others are forbidden to build." Count Temporal's lines the same way as the others. Change line 99 to: "By default each sends at least once. Temporal can be set to at most once per activity with `maximum_attempts=1`. mz-agents makes at most once the declared class of the action."

### F7. No availability is the largest operational cost and Section 7 does not contain it

- **Severity:** overclaimed (by omission in the section titled "Costs and limitations")
- **Text:** Section 7, lines 684 to 708, has seven bolded costs. None is availability. The abstract (line 5) and Section 9 (line 724) do not mention it. Section 5.4, line 540, sells the same fact as a virtue: "The runtime is thin and restartable." Section 6.3, line 674: "Running several for availability is unsafe for cost, not for effects".
- **Evidence:** Section 6.1 assumption 2 (line 629): "There is no failover, heartbeat or standby." `COMPARISON.md:118` scores it 5 of 5, the worst possible, against 1, 2 and 2. Also unstated anywhere: while the runtime is down, settle windows keep elapsing and timers keep firing, so a restart meets a burst. Recovery "assumes the runtimes before it have stopped" (line 598) with no fencing, so a supervisor that restarts a hung but live runtime gets the double invocation and double model spend that line 629 describes. The measurements ran on a single-node emulator, so Materialize's own availability and its restart rehydration are untested. "Unsafe for cost, not for effects" also undersells it: two runtimes record "the same version twice" (line 629), and a double model call with a non-deterministic model gives two answers for one fingerprint.
- **Rewrite:** Add as the first paragraph of Section 7: "**Availability.** One runtime per engine schema, no standby, no failover, no fencing. While it is down nothing is invoked, admitted or sealed. Nothing is lost, but work queues behind the outage. A supervisor must guarantee the old process is dead before starting a new one. Temporal, Restate and DBOS all run several workers that take over each other's work. This is the main reason not to run mz-agents for a workload with an uptime target." Add one clause to the abstract: "...and measured costs, among them a single runtime with no failover and about half a second per awaited answer."

### F8. The paper is pitched at agents and Section 7 says it is not for them

- **Severity:** overclaimed
- **Text:** Title: "mz-agents". Abstract, line 5: "Long-running business processes, and the agentic workflows built on language models, share a shape". Section 7, line 698: "This design is for processes that run for minutes to days, not for tight loops or interactive chat."
- **Evidence:** S5, the only agent scenario, is one of two where mz-agents does not win (`COMPARISON.md:24`, Restate 1, mz-agents 2). `COMPARISON.md:60`: "slow for interactive chat". `comparisons/mz_agents/NOTES.md:64`: storage "grows with the square of the conversation's length". The running example in Section 4.2 makes two model calls and is a business process with a classifier, not an agent loop. No measurement shows a multi-turn tool-using agent.
- **Rewrite:** Abstract, first sentence: "Long-running business processes, including those that call language models for a decision, read data that keeps changing..." Add to Section 1 after the three requirements: "The target is a back-office process that makes a few model calls and waits hours for people and data. A conversational agent with many fast tool turns is a poor fit: each turn costs about half a second of engine time (Section 7)."

### F9. "One hop: 0.50 s" is a blend that the inline shortcut flatters

- **Severity:** overclaimed
- **Text:** Section 7 table, line 690: "One hop: a call's request to the case's next run | 0.50 s". `README.md:54`: "about half a second on the emulator".
- **Evidence:** `baseline.py:74` to 82 takes the mean over the first 50 `list_page` calls of S6 with `Simulation`'s default `eager_calls=4` (`src/mz_agents/testing.py:397`), so 40 of the 50 samples are answered inside the invocation and skip the `open_calls` and `due` subscriptions. The inline path applies only to "model and tool calls it asked for the first time" (line 574). Every other wake-up takes the subscription path: an approval answer, a signal, an effect outcome, a child result, a timer, and a change to a source row, which is the product's headline case. That path measured 0.711 s (16-2, inline off), 0.756 s (phase 12) and 0.67 s (phase 15). The 0.50 also varies from 0.451 to 0.498 across the three phase 17 runs, is a mean with no percentile, and is taken with one case running, a stub tool that returns at once, a local emulator and no CDC hop. The trigger a production user cares about is source commit to effect admitted. That is CDC lag plus a hop plus the settle window (30 s for the refund in Section 4.1), and it is not reported.
- **Rewrite:** Two rows. "Hop, call answered inline (first-time model or tool call) | about 0.45 s". "Hop through subscriptions (approval, signal, outcome, timer, row change) | 0.67 to 0.76 s, three runs". Then: "Means over 50 hops of one idle case on a local emulator. No tail latency, no concurrent load and no CDC source were measured. A decision becomes an external write no sooner than one hop plus the action's settle window."

### F10. Hydration is quoted without the DDL time a deploy also pays, and from one point of a 1.4 to 3.9 s spread

- **Severity:** overclaimed
- **Text:** Section 7, line 694: "Hydration of every engine index over 1,000 waiting cases | 3.0 s". Line 700: "dropping and recreating them over 1,000 waiting cases takes about 3 s to hydrate, which a deploy pays."
- **Evidence:** Every baseline file also records `redeploy_ddl_seconds`: 7.68 s in phase 17-3, 5.99 to 8.61 s across phases 15 to 17, 18.7 s in phase 12. `baseline.py:129` stops the runtime before the DDL, so the engine is dark for DDL plus hydration, about 10.7 s in the cited run, not 3. Hydration itself ran 1.37, 1.91, 2.56, 2.73, 2.73, 2.98, 3.73, 3.74 and 3.93 s across the nine files, a factor of 2.9 on identical or near-identical work. It was measured at one size, 1,000 pending cases with about 4 intent rows each. Nothing supports extrapolating to 100,000 cases or to cases with long loops. "A deploy" here means every change to any manifest, because `mz-agents deploy` regenerates the DDL from the union of manifests (line 588).
- **Rewrite:** "Redeploy of the 55 engine views over 1,000 waiting cases | 6 to 9 s of DDL, then 1.4 to 3.9 s of hydration (nine runs). The runtime is stopped throughout. Measured only at 1,000 cases." In the View maintenance paragraph: "a deploy pays about 10 s of engine downtime at this size. We have not measured how it grows."

### F11. "No determinism rules beyond 'be a function of what you read'" contradicts Sections 6.1 and 7

- **Severity:** overclaimed
- **Text:** Section 1, contribution 4, line 30: "a workflow is one ordinary async function that reads through a context object and declares effects, with no determinism rules beyond 'be a function of what you read'". Section 4.2, line 348: "The code is straight-line Python with ordinary control flow."
- **Evidence:** Section 6.1 assumption 3 (line 630): "User code does no I/O outside `ctx`, reads no clock but `ctx.now`, and uses no randomness." That is the same list Temporal's sandbox enforces, and here the SDK "documents the rest". Section 7, line 706, "Rules an author keeps", adds three that replay systems do not have: return rather than wait after changing your mind, or the effect is held; put a decision that reads a field its own effect changes inside a step; learn three identity scopes. Line 350 adds a fourth: "Prompts are memo keys", so a prompt must contain only what the answer should depend on. `comparisons/mz_agents/NOTES.md:98` adds a fifth: "Code before a `ctx.each` loop must be cheap and reach the loop on every run". The NOTES file's own heading for this is "Some rules still live in the author's head". Breaking a Temporal rule fails loudly with a nondeterminism error. Breaking "return rather than park" silently holds a refund.
- **Rewrite:** "...with a different set of rules from replay: no ordering constraint on commands and no versioning API, in exchange for purity (no clock, I/O or randomness outside `ctx`) and four authoring rules listed in Section 7, two of which a lint checks." Add to Section 7 that a violation of the unlinted rules is silent.

### F12. "The runtime holds no decision logic" and "decides nothing"

- **Severity:** overclaimed
- **Text:** Abstract, line 5: "The runtime holds no decision logic." Section 1, line 23: "The runtime decides nothing." Section 9: "a thin mover of rows".
- **Evidence:** Section 5.5 gives the runtime these decisions: whether to answer a call inline or leave it to `open_calls` (line 574, `eager_calls`, `eager_time`); whether an attempt may be sent, by reading attempt history against the `ttl` and `max_attempts` (line 578); how to classify an outcome as retryable, permanent or unknown; when to adopt a stuck effect (the 60 s sweep and five minute threshold, line 578); backoff and concurrency (line 555); when to restart a read transaction (`max_rounds`, `max_hold`, `max_keys`, line 572); and what maintenance deletes. This matters to the cost argument because a second runtime implementation, or a second runtime instance, must reproduce all of it.
- **Rewrite:** "The runtime holds no workflow state and makes no admission, validity or ownership decision. It owns retry timing, attempt accounting against the outbox, inline answering and maintenance."

## Unclear

### F13. The measurement setup is under-described and every figure is n = 1

- **Severity:** unclear
- **Text:** Section 7, line 686: "measured on the Materialize emulator (`materialize/materialized:v26.47.0` in Docker) on one laptop, with the methods recorded in ...baseline-phase17-3.json".
- **Evidence:** No CPU, core count, memory or Docker resource limit is given. Each figure is one run. The repository holds three runs of the same phase (17-1, 17-2, 17-3) and the paper cites the last. Across those three, S6 moves 15 percent (89.7 to 102.9 s) and hydration 46 percent (2.56 to 3.74 s). The emulator is a single process with no replica, no network hop and no object store latency, so none of the figures is a prediction for Materialize Cloud or self-managed. The paper does not say whether they would be better or worse there. The cited file does not record `eager_calls`, `concurrency` or `time_scale`, though the S6 run uses `time_scale=600` and the waiting run `time_scale=1` (`baseline.py:60`, 157).
- **Rewrite:** "Measured on [machine, cores, RAM], Docker limited to [N] CPUs and [M] GB, emulator v26.47.0, runtime defaults (`concurrency=16`, `eager_calls=4`). Each figure is the range over the three phase 17 runs. The emulator is one process on local disk. We have not run on a replicated cluster and do not know how the figures move."

### F14. Throughput, concurrency and fan-out are argued, never measured

- **Severity:** unclear
- **Text:** Section 5.4, line 534: "evaluated for every live run on every change to any input, by the dataflow, at the cost of the change rather than the cost of a scan." Section 7, line 700: "a working set proportional to the number of live reads". Line 702: "A change to a widely read key... invalidates every run that read it outside a sealed scope, and every one re-runs."
- **Evidence:** `baseline.py` measures one S6 case alone, and 1,000 idle cases. It reports no cases per second, no hop latency under load, no time for 1,000 cases to reach their approval (the script waits for it at line 182 and discards the duration), and no fan-out. In S1 the policy row is read inside `choose`, which stays unsealed while it waits on the approval, so a policy change re-runs all 1,000 waiting cases through 16 slots. At 0.5 to 0.7 s per hop that is an estimate of half a minute to a minute, unverified. A team sizing this against Temporal has no number to use. The claim that validation costs "the change" is true of the join but leaves out that each invalidated run is a full body execution over HTTP plus two transactions.
- **Rewrite:** Add table rows from `baseline.py`: "Time for 1,000 cases to go from started to waiting", "Time to re-run 1,000 cases after one shared key changes", "Hop latency with 100 cases active". Until then, add: "We have not measured throughput or behavior under concurrent load. The runtime runs 16 handlers per queue by default."

### F15. Footprint is one sentence with no size, and the comparison to "the cost of a scan" hides who pays

- **Severity:** unclear
- **Text:** Section 7, line 708: "A deployment is a Materialize cluster, a CDC pipeline per source system, a runtime process and the endpoints. It does not shrink to a library on Postgres or a single binary."
- **Evidence:** No cluster size, memory, or cost is given. 55 views with `WITH MUTUALLY RECURSIVE` definitions are maintained continuously whether or not any case is active, so the system has a standing cost at zero load that DBOS (a library) and Restate (one binary) do not. The README says so (lines 29 to 31, "a standing cluster"). The paper does not. Section 5.3, line 499, also implies each bound relation needs logical replication enabled on the other team's Postgres, which is an organizational cost on teams the README describes as unable to change.
- **Rewrite:** "A deployment is a Materialize cluster that runs continuously, including when no case is active; logical replication enabled on each source database, which its owning team must grant; a runtime process; and the endpoints. We have not sized the cluster. A team that already runs Materialize pays the 55 views. A team that does not pays for Materialize itself, and should compare that with the poller it would otherwise write."

### F16. Is the narrow claim narrow, and is it defended?

- **Severity:** unclear
- **Text:** `README.md:27`: "built to be the best system for decisions that track other systems' data, and for effects that must not repeat." Section 9, line 724, as quoted in F1.
- **Evidence:** The README states the claim and its bounds well (lines 27 to 31 and the table at 48 to 57). The paper never states it until its last sentence, and its abstract and introduction argue the broad case: that replay "forces control-flow determinism onto application code" and that mz-agents has "a different foundation". The claim also has two halves with unequal support. The first half, tracking others' data, is specific and is where S2 and S3 show a real structural difference, though without CDC (table above). The second half, "effects that must not repeat", is what every durable-execution system claims. The actual differences are narrower: effect identity is global across cases (S4), non-idempotent actions are at most once by declaration, and an omitted effect is undone. Finally, "best" needs the incumbent's best answer. A Temporal team would say: Debezium to a signal is a one-time platform cost, after which S2 is a 20-line signal handler, and it keeps HA. The comparison prices that pipeline as 4 of 5 per scenario and prices Materialize plus CDC as 0.
- **Rewrite:** Move the README's "What it is for" paragraph and "Where it loses" table into Section 1, before the contributions. State the second half precisely: "effects deduplicated by content across cases and undone when no case declares them" in place of "effects that must not repeat". Add the break-even: "If a team already runs a CDC-to-signal bridge and needs failover, a replay engine with that bridge covers S2 and S3 with more code and higher availability. mz-agents is the better choice when the reads are many, ad hoc and owned by other teams, the process is slow, and a restart of minutes is acceptable."

## Minor

### F17. Quadratic seal storage for conversations is absent from the paper

- **Severity:** minor
- **Text:** Section 7, line 696: "the rows a run writes stay constant as a loop grows."
- **Evidence:** True for row count: 1,856 intent rows over 202 runs is 9.2 per run. But `comparisons/mz_agents/NOTES.md:64`: "Each iteration's seal holds the history as its state, so storage still grows with the square of the conversation's length." COMPARISON.md charges Temporal and DBOS with quadratic growth on S5 and Restate on S3 (line 82), and does not charge mz-agents.
- **Rewrite:** "...the rows a run writes stay constant as a loop grows. Their size does not: each iteration's seal stores the loop state, so a loop that accumulates (a chat transcript) stores bytes quadratic in its length."

### F18. Related work omits the systems the README names and the closest prior pattern

- **Severity:** minor
- **Text:** Section 8, line 716, cites only Temporal and Azure Durable Functions under "Durable execution".
- **Evidence:** Restate, DBOS and Golem appear in the README's loss table and in `comparisons/` and are not cited. The model "declare what is needed, diff against what exists, withdraw the rest, level-triggered" is the reconciliation loop of Kubernetes controllers, and self-adjusting computation is the closest prior for re-execution on changed reads. A reviewer will name both.
- **Rewrite:** Add one paragraph citing Restate, DBOS and Golem with the one-line distinction for each (journal, Postgres checkpoints, WASM snapshot), and one sentence: "The ownership rule is a reconciliation loop in the sense of Kubernetes controllers, with a commit gate where a controller would act directly."

### F19. "It subscribes to four views" understates the read surface

- **Severity:** minor
- **Text:** Abstract, line 5, and Section 5.1, line 447: "It subscribes to four views and moves rows."
- **Evidence:** True of `SUBSCRIBE`. The runtime also queries `admissible`, `key_holders`, `sealable`, `stuck_effects`, `world_rows`, `current` and the maintenance views (Sections 3.7, 5.5, 5.8). "Four views" beside "55 views" in Section 7 invites the question of what the other 51 cost, which the paper does not answer.
- **Rewrite:** "It subscribes to four views, point-reads about a dozen more, and moves rows."

### F20. The settle window is a latency cost presented only as a safety feature

- **Severity:** minor
- **Text:** Section 3.7, line 198: "The settle window is a stabilization delay... It is a heuristic, not a guarantee."
- **Evidence:** Section 4.1 sets `settle=timedelta(seconds=30)` on the refund and 1 s on mail. Section 7 lists no latency cost for it. Every external write is delayed by its window on top of the hop, and the saga in S7 pays it per booking and again per cancellation (`tests/examples/test_comparisons.py:323`: "Each cancellation waits for the newer one, then for its settle window").
- **Rewrite:** Add to Section 7 "Latency per hop": "Every effect also waits out its action's settle window before it is sent, 30 s for the refund in the running example. A saga of n effects and its unwind pay it 2n times in sequence."

## What a team running Temporal, Restate or DBOS would say

1. "You scored us 4 for needing a CDC bridge and scored yourself 1 while requiring Materialize and a CDC bridge." (F6)
2. "Two of the three systems you beat were never started." (F1)
3. "Our workers fail over. Yours is one process with no fencing, and that sentence is not in your costs section." (F7)
4. "Your 4 KB is 17 to 27 KB on disk by your own earlier runs, and you never measured memory, which is what your cluster bills on." (F2)
5. "Your half-second hop is mostly an inline shortcut. The path a chargeback takes measured 0.7 s without CDC, and you add a 30 s settle window before the refund moves." (F9, F20)
6. "You call the system agents and then say it is not for chat." (F8)
7. "Show me one number above 1,000 cases or one case at a time." (F14)

## Numbers checked and found consistent

- Section 7 table: 0.50 s (0.498), 99 s (99.4), 202 runs, 1,856 intent rows, 55 views, 3.0 s (2.98), about 4 KB (4,053 logical). All match `baseline-phase17-3.json`.
- "The rows a run writes stay constant": 1,856 / 202 = 9.2 rows per run, down from about 20,900 rows before loop checkpoints (phases 12 to 16-1).
- `COMPARISON.md` S6 figures match the same file.
- The README's loss table is more candid than the paper's Section 7 and should be the model for it.
