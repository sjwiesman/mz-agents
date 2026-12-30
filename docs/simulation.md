# Simulation

The simulator runs the real listener, engine, dataflow and Python SDK workers in one thread on a virtual clock. It stands in for Materialize, the network and the providers, and it breaks them on purpose. A run depends on its [schedule](../tests/simulation/schedule.py) and nothing else, so a failure repeats every time, in every process.

```text
schedule ─► rows, workers, faults ─► listener ─► engine + DDIR ─► properties
                                        │
                                        └─► journal ─► mz-workflows replay
```

A schedule is data and not a seed. It lists the rows and when they change, the workers, the faults and the code that misbehaves. A saved schedule keeps its meaning when the generator changes.

## Run it

It needs the release build of the DDIR server, and no database.

```sh
eval "$(scripts/build_ddir.sh --release)"
uv run pytest -q tests/simulation
uv run python -m tests.simulation.search faults            # strike once at every event of every path
uv run python -m tests.simulation.search switches          # activate and go back throughout every path
uv run python -m tests.simulation.search random -s 600     # random schedules for ten minutes
uv run python -m tests.simulation.search random --healthy  # the same workloads without a fault
uv run python -m tests.simulation.search explore -n 90     # rotate through the workload families
uv run python -m tests.simulation.search explore --family market -n 20
uv run python -m tests.simulation.search pairs -n 100      # strike during recovery on either worker
uv run python -m tests.simulation.search replay FILE       # one saved schedule
```

A search saves the original schedule and a diagnostic report for every failure in `tests/simulation/found/` before shrinking. Use `-o DIR` to keep campaigns separate. The report includes the broken properties, fingerprint, observations and, when the simulator returns normally, the provider trace, history and published versions. `coverage.json` counts completed schedules per workload and how many reached each event. A scheduled fault, a hit, a change to the bytes and an accepted reply are different observations.

## Generated workloads

`random` mixes the original shop with `explore` every fifth seed. Use `--start` to select the first seed and `-n` to bound a search. `--healthy` removes faults, hostile inputs, conflicting code and kills while keeping ordinary changes in load, connection speed and builds. The [generators](../tests/simulation/generate.py) vary progress, fence and publication delays independently. Simultaneous changes in the new workloads commit together after startup.

| Family | What the [checks](../tests/simulation/checks.py) compare |
| --- | --- |
| `booking`, `lookup` | A conditional counter, a permit for in-flight work, changing supply and a competing request. The provider, lookup and manual settlement can race while an independent quote runs. |
| `market` | Actions, allocations, promotions and decisions draw from one pool. Reconstruct occupancy from starts, receipts and bindings. |
| `tour` | A three-step saga races a second workflow for charge and packing receipts. Check ownership, the failed action, and reverse compensation order even while an undo is unresolved. |
| `decisions` | Overlapping pages bind atomically. The earliest eligible vote or timeout determines a review. |
| `agents` | Scripted agents delegate, propose purchases, recover from invalid requests and commit through tools. Check the provider against the approved cases. |
| `warehouse` | Race delayed inventory snapshots with purchases, refusals and uncertain outcomes. Compare provider shipments, receipts and outstanding reservations. |
| `accounting` | Run competing jobs under rolling token estimates, measured usage, reusable slots and live prices on windowed credit. Reconstruct admission limits at each start. |
| `timers` | Move and revoke timers while a required view loses and regains readiness. Check every wakeup against the input history. |
| `graph` | A frozen price, a loop, grouped versioned observations with expiry and a downstream reader agree with the pinned inputs. |
| `isolation` | Move process losses across rollback, provider waits, duplicated keys and interrupted driver readiness. Check that a retry has no neighbors and that competing work finishes. |
| `recovery` | Repair crashing inputs across retry delays with nobody to force retries. Check for early retries and missing wakeups. |
| `keys` | Accounts, leases and receipts whose keys differ in one control character, separator, prefix or normalization form. Older workers send U+0000. Compare the exact key and amount of every grant with the public balances. |
| `programs` | Two drivers run generated combinations of reads, guarded calls, sleeps, freezes and holds over shared inputs. A sequential reference checks each seal, sleep, hold and answer at its own cut. |
| `proposals` | Claims and holds compete while faults change what some of them ask for, and their owners try again. Work out every grant, refusal and balance from the rules that arrived. |
| `builds` | The first digest of a build is wrong, missing, early or that of a worker that leaves, while builds take turns. Compare every admission with a model of the protocol. |
| `supplies` | Limits of pools and prices in conditions are absent, late, withdrawn or restored. Each request that waits has to name exactly what it lacks, pass only once that is there, and hold up nobody else. |
| `needs` | Rows that a function cannot do without come late, change, vanish, appear twice or lose readiness. A read, a call, a freeze, a loop, a decision, a decision that needs another one and the holder of a berth all wait for them. One holder sleeps in a later call, and another one asks a call that can sleep before it asks for its berth. A freeze can sit inside a call, behind other rows. Two pages share a record. Nobody answers, freezes or lets go while the row is missing, everybody continues once it is there, and `missing_rows` names exactly what is lacking. Each seal, berth and decision has to be right at its own moment. A wait ends or runs again only after something that it depends on has changed, or when a run ends that began with other rows or another build. |
| `settlements` | A person says no to a letter around the moment it goes out again. The repeat takes effect and its answer is lost, or it answers normally, or never happens. A letter in doubt has no answer, and at the end the answer matches the provider. |
| `copies` | Orders, prices, limits, pages, requests and votes get a second row, equal or not, for a while or for good. Work out from the tables who cannot go on and which row is to blame. The failures have to name exactly those, and only while the row is there twice. |
| `replacements` | Orders change what they hold while the provider refuses, loses or delays the change. A reservation differs from the local grant only if the provider refused what the grant is for and no change succeeded since. Then it is what it was before. |
| `links`, `packets` | Shared slow connections, departures, full buffers and large round trips near 64 KiB and 1 MiB alongside a short quote. |

`pairs` runs a first loss, observes the events that follow it and uses those positions to place the next fault. It includes the single-loss controls. It tries both separate processes and workers sharing one connection.

### Generate workflows and sweep their timing

```sh
uv run python -m tests.simulation.search explore --family programs --start 0 -n 48
uv run python -m tests.simulation.search explore --family programs --start 22 -n 1 --healthy --sweep 3
```

Each `app.programs` row stores the [instructions](../tests/simulation/programs.py), revision and deadline. Block 0 is the workflow. It can call a compute, which can call another compute. For example, the following program holds a seat, sleeps in a call and then uses the same frozen answer from two positions if `a` is odd.

```json
[["hold", "call 1", "freeze c"], ["sleep", "if a 2"], ["freeze c"]]
```

The two drivers see the same changing inputs. Each can switch programs on a later revision. A third driver sometimes shares one frozen question between a caller and helper. An instruction such as `remember b c` freezes `c` if `b` is odd while leaving the helper's returned value unchanged. This exercises changes of evidence that a caller cannot detect by comparing return values.

The checker expands the path independently, stops at the first missing read, future sleep or unsealed question, and checks the ledger and exact missing rows at drain. Coverage counts adjacent steps on paths that returned a checked answer. Separate events count a hold acquired during sleep, a freeze after sleep and use of a frozen value after withdrawal.

With `--sweep R`, `-n` counts base schedules. For each passing base run, the search withdraws one input at each millisecond from `-R` through `+R` around an observed seal or a recorded sleep deadline. It targets the frozen key or live reads before sleep, falling back to `a` when no live read preceded sleep. It skips absent inputs, overlapping duplicate cases, startup and edits already scheduled for the same key at that time. An edit can change which events happen. Check the observed interactions in `coverage.json` as well as the counts of timing controls and variants. Every variant is an ordinary replayable schedule. Shrinking can remove a single instruction or a whole call by removing its caller's instruction.

## Faults

| Fault | What it does | What the runtime sees |
| --- | --- | --- |
| `kill` | The process ends with all of its workers and never continues | A closed connection, at once or later |
| `cut` | The connection ends. The process lets its jobs end, although nobody hears of it, and connects again | The same |
| `stall` | One worker pauses at a particular event | Silence on one lane |
| `freeze` | All workers on the connection stop reading and writing for a while. The provider can continue. | Delayed traffic on all lanes |
| `garbage`, `empty`, `truncate`, `repeat`, `previous` | One frame is wrong, or one too many | A bad frame |
| `corrupt` | One field of a frame is wrong. A schedule can name the field and the change | A lie. The answer can then be wrong, but the ledger must still follow from what was said |
| A mood | User code raises, refuses, hangs, cannot tell, returns a wrong value, answers late or kills its process. Or the provider acts after everybody has stopped waiting (`stray`) | Whatever the SDK makes of it |
| `until` | Somebody removes a worker for good. It leaves as it does after SIGTERM, or it is killed | `Leave`, or a closed connection |
| A switch | Somebody deploys and activates another build, or goes back to an earlier one. It can have no workers yet, or other code than its first worker | An edit |

A fault strikes at the nth frame sent or received, some time after a frame is out, just before or after a provider call takes effect, or at a time. Several faults can strike in one run.

## Properties

The [application](../tests/simulation/shop.py) has a path for each kind of request. The [properties](../tests/simulation/run.py) check the provider record, input rows and public views. The [scheduler checks](../tests/simulation/line.py) observe which jobs are ready and which slots are occupied, maintain a separate queue in Python and predict each assignment.

**Process history.** The simulator records outcomes by assignment ID and applies them when the corresponding completion reaches the dataflow. At each closed timestamp it counts driver copies using the workload's bindings and tracks blocked sources, terminal bindings and running assignments. Its independent death counts determine which evaluations must run alone. It checks the runtime's retained counts and isolation flags, the process chosen for each start, and whether another job joins before release. Run `uv run --locked python -m tests.simulation.search explore --family isolation --start 0 -n 10` for a sweep including withdrawal, key reuse, and replies between crashes.

**Consecutive replies.** In a fast schedule the fence query takes one millisecond and worker messages take no time. An empty publication leaves the subscription asleep. The [generator](../tests/simulation/generate.py) moves a driver, dependency or page edit across a reply. Ticket 1 can then return for the same owner at 10 and 11. The simulator follows the two assignment IDs separately and checks that each accepted node replacement and complete bid carries its own cut time.

**Published scheduler state.** The simulator reconstructs the [queues and assignments](introspection.md#worker-capacity-and-progress) from the writer’s batches. After every cut it checks queue membership, eligibility times, isolation flags, running jobs and active slots against its independent model.

[Mutants](../tests/simulation/test_mutants.py) show that the properties can fail. Each one breaks the runtime in one way, such as sending a lost action again, and names the property that has to notice. Timing-sensitive cases also list the events the healthy run must reach in `requires`. For example, a stall during registration cannot test expiry of an evaluation lease. A missing event identifies a schedule that missed its target before the test injects the defect. The generated controls also perturb final values, retract bindings and change balances one at a time. Restoring the publication must restore a clean result.

`SOMETIMES` in `run.py` lists what a search has to come across, such as a call that takes effect after the runtime has given up on it. `random --sometimes` fails if one of them never came up, because then the search proves little.

**Workers come and go.** In about a third of shop schedules up to six more workers join at some time, and some of the workers leave. An equal one always stays, because otherwise the rest of the work would rightly wait forever. The simulator expects a normal close for a departing worker with no injected fault. A [valid evaluation timeout during departure](simulation-findings/README.md#worker-departure-and-evaluation-timeouts) can also trip this check.

**Workers share processes.** In about half of the shop schedules each worker gets up to three others in its process. When one of them kills the process, all of them are lost at the same moment. In some of these schedules the code for one or two orders crashes two or three times, or always, while other orders arrive.

**Publication.** The simulator copies each output of the dataflow before the bridge converts it. Every commit must hold exactly those keys, values, balances and operations, including tombstones. At the end nothing is left unpublished. Two accounts with equal balances are still two accounts.

**Changed proposals.** The simulator [follows each frame](../tests/simulation/proposals.py) from the worker that wrote it to the ledger. A changed frame can get lost, be refused, belong to a job that is dropped, arrive out of date, count or win. The balances are worked out again from the proposals that the runtime accepted. A grant needs room for everything that it takes, a refusal needs a pool that is short, and each charge appears once in the same commit. An unchanged proposal also has to ask for what the application says. The report lists every changed proposal that won, with what its worker meant. An answer is excused only while it rests on a changed frame. The next clean attempt has to be right again.

`faults` changes every field of every kind of message on each path, in every way that keeps it readable.

**Workers and builds.** [A separate model](../tests/simulation/builds.py) keeps the first digest of each build and language, and says whether a worker gets a slot, has the wrong code or finds no room. Each assignment also needs a connected worker of the active build at its start. Answers are compared with the code that the workers of a build really run, whatever their digest says. If no worker that stays fits the active build, its missing answers wait and the report names them. All other checks still apply, and the full ones do again once a build with a worker is active.

**Missing numbers.** A request may wait at the end only for a number that its rows or its accepted rules need and nobody supplies. `waiting_requests` has to give that reason and no other. A refusal while the number is missing is wrong too, because it could never be taken back.

**Missing rows.** A function may wait at the end only for a row that it needs and that does not exist. `missing_rows` has to name that row and no other. Every commit is checked, so a row that has just arrived, or that only an earlier version of the driver asked for, must not be listed. A decision leaves the list in the commit that shows its result. Only a driver that is gone lets go of a hold, and a hold takes only an amount that its row asked for since the last change. The simulator follows the seals of the dataflow, so an answer that `ctx.freeze` has settled must reach its caller even if the rows go away before anybody has seen it. All visible answers are compared with the rows again at every commit.

**Recovery timing.** The simulator reads each outstanding evaluation's loss time and counts at the input cut. It calculates the earliest retry using the [protocol](protocol.md#who-is-to-blame) and checks each assignment against that time. A repair can prevent a failure from appearing while the pause still applies. The simulator allows its usual 90 seconds for progress after a retry becomes eligible, with at most five minutes of extra time per run. It returns as soon as the work settles.

**Connections are slow.** Every process has one connection for all of its workers. In about a third of shop schedules it carries only a few bytes in a millisecond and has room for 256. Whoever writes then waits until the other side has read, as at a real socket. Two sides that wait for each other would lose the connection, and the property `connected` notices that. The packet workload also sends long frames. [test_packets.py](../tests/runtime/test_packets.py) checks packet framing directly and [test_connections.py](../tests/runtime/test_connections.py) covers real sockets.

When a clerk is present, they settle unknown outcomes from the provider record, retract premature answers and retry twice per failure kind, function and build. Schedules with `clerk=0` exercise automatic recovery and unresolved outcomes.

## When a search finds something

A search shrinks what it found for five minutes. A smaller schedule has to break the same property with the same unusual events, such as an accepted change, and may not break another property or wait for something new. The `.finding` file has the observations of the original and of the reduced run. `shrink FILE` makes a schedule smaller that is still long.

CI and nightly searches file [simulation-failure issues](https://github.com/sjwiesman/mz-agents/issues?q=is%3Aissue+label%3Asimulation-failure) for minimized schedules. Each issue contains the schedule, the violated property, the final replay result, the tested commit and commands to reproduce it. The title shows the first 16 digits of a SHA-256 hash of the property and the schedule. The hash ignores JSON key order and the descriptive `note` that carries the seed. It includes every replay input, including jitter and timing.

The [reporter](../scripts/report_simulation.py) groups duplicates across shards in one run attempt. A later occurrence adds a comment linking to the new run and artifact, reopening the issue if necessary. The full hash in the issue body keeps the match intact when the title changes. Original schedules, missed coverage and unrelated job failures do not create issues.

To investigate a finding, follow these steps.

1. Read the shrunk schedule. `replay FILE --journal LOG` records the session, and `mz-workflows replay LOG` prints every frame and row.
2. Decide which side is wrong. A property or the stand-in for Materialize can have a bug too. `random --healthy` checks those.
3. Record the evidence in the [findings log](simulation-findings/README.md). Keep diagnostic schedules outside the pytest collection.
4. Treat the failure as missing simulation coverage. Extend a workload, generator, fault or property until it can find the whole class of failures. Check that the relevant events actually occur and that a healthy control passes.

The [repository rule](../CLAUDE.md) applies however a bug is discovered. A bug-specific test requires conclusive, documented proof that simulation is the wrong method. Existing regression files still run.

## Limits

The simulator trusts its [model of Materialize](../tests/simulation/materialize.py). It has no real sockets, no process death and no Java or TypeScript workers. A [check with real processes](../tests/conformance/embedded/README.md#kill-freeze-and-stop-workers) covers those with a few chosen faults and one graceful stop, and the engine tests cover the real database.

## Where it runs

- **Every push to a pull request**, unless a newer one cancels it, and every push to `main` or `sdk`. The saved schedules, the short ones around each fault, the mutants and ten minutes of random search. The check with real processes runs in all three languages.
- **Every night.** [nightly.yml](../.github/workflows/nightly.yml) strikes at every event, switches builds throughout every path, and searches at random for 90 minutes on each of three machines. GitHub starts it only if the file is also on the default branch.
- **Before a new DDIR server.** Set `MZ_WORKFLOWS_DDIR_SERVER` to the new binary and run the same commands.

The seeds come from the number of the CI run, so no two searches try the same schedules.

### Reporting from Actions

Search jobs keep read-only permissions. Upload the search directory on failure as `schedules-ATTEMPT-SHARD-COMMIT` using the run attempt, a numeric shard or `ci`, and the full SHA of the tested checkout. Each minimized JSON has a matching `.finding` file. Call [simulation-issues.yml](../.github/workflows/simulation-issues.yml) once after the search jobs finish, as in the nightly workflow. Its job serializes issue updates across workflows and creates the label on first use.

For scheduled searches, the default branch needs the nightly workflow, the reporting workflow and `scripts/report_simulation.py`. The nightly workflow tests `main`. Fork and Dependabot pull requests also need the reporting workflow and script on the default branch. Their read-only CI runs upload artifacts and the reporting workflow reads them after completion, without running pull request code.

## Deployment histories

Run `uv run pytest -q tests/simulation/test_upgrades.py` to exercise deployment and activation against a simulated catalog. Each seed mixes 40 commands with changes in worker availability and open operations. The independent model checks compatibility against all registered builds, including rollback, forced activation and the catalog state after a refusal. Replay one history with `uv run pytest -q 'tests/simulation/test_upgrades.py::test_deployment_history[7]'`.

## Retention and cleanup

Run `uv run pytest -q tests/simulation/test_maintenance.py`. Each generated run records the actual DDIR trim commands and checks lookup retention against outstanding pins at every cut. The same publication stream then feeds two simulated mirrors. Both run the runtime maintenance code with random page sizes and interleaved writes. One supports blind retraction and the other uses keyed deletion. The simulated mirror implements the obsolete-row selection and write effects in memory.

## Java and TypeScript worker simulations

The optional cross-language campaign uses the Java and TypeScript worker test kits. It needs the [Java build tools](../sdk-java/README.md#test-the-sdk), Node 24.2 or later and both targets of the SDK core. The Java build fetches the matching Protobuf compiler. The campaign runs locally without a service or a database.

```sh
rustup target add wasm32-unknown-unknown
cargo build --locked --release --manifest-path sdk-core/Cargo.toml -p mz-sdk-ffi
cargo build --locked --release --manifest-path sdk-core/Cargo.toml -p mz-sdk-ffi --target wasm32-unknown-unknown
npm ci --prefix sdk-typescript --ignore-scripts
npm run build --prefix sdk-typescript
uv run python -m tests.simulation.sdk --start 0 -n 128
```

Each seed generates reads around a deadline, by a workflow that goes on without the row and by one that waits for it, and a sequence of provider replies for a three-step saga. The kits run a fresh invocation for each snapshot. The Python model checks the ordered requests, targets, wakeups, waiting and paused states, result, failed action and reverse compensation order. The SDKs share the Rust core, so each must independently match the model. Replay `order-17` with `--start 17 -n 1`. The kits supply replies directly and do not simulate transport or persistence between invocations.
