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
uv run python -m tests.simulation.search replay FILE       # one saved schedule
```

A search prints which interesting things it reached, such as a worker that died after its call took effect. Then it shrinks one failure of each kind and saves it under `tests/simulation/found/`. A property that never fails in a search that never reached anything says nothing.

## Faults

| Fault | What it does | What the runtime sees |
| --- | --- | --- |
| `kill` | The process ends with all of its workers and never continues | A closed connection, at once or later |
| `cut` | The connection ends. The process lets its jobs end, although nobody hears of it, and connects again | The same |
| `stall` | The process stops for a while with its connection open | Silence |
| `garbage`, `empty`, `truncate`, `repeat`, `previous` | One frame is wrong, or one too many | A bad frame |
| `corrupt` | One field of a frame is wrong | A lie. The answers can then be wrong, and the runtime must still survive |
| A mood | User code raises, refuses, hangs, cannot tell, returns a wrong value, answers late or kills its process. Or the provider acts after everybody has stopped waiting (`stray`) | Whatever the SDK makes of it |
| `until` | Somebody removes a worker for good. It leaves as it does after SIGTERM, or it is killed | `Leave`, or a closed connection |
| A switch | Somebody deploys and activates another build, or goes back to an earlier one. It can have no workers yet, or other code than its first worker | An edit |

A fault strikes at the nth frame sent or received, some time after a frame is out, just before or after a provider call takes effect, or at a time. Several faults can strike in one run.

## Properties

The [application](../tests/simulation/shop.py) has a path for each kind of request. Its provider writes down what really happened. The [properties](../tests/simulation/run.py) use that record, the rows and the public views. They never ask the engine what it thinks should be true, with one exception. To judge the [order of the jobs](../tests/simulation/line.py), the simulator reads from the dataflow which jobs are ready and which workers are free. It then keeps the line itself, as a plain dict, and compares every assignment with it. It also keeps a ledger of how each job ended and who ran beside it. The ledger says who has to run alone, and whether a job that was given up had only itself to blame. The properties hold at every commit, or once the faults have stopped and the work is done. Each version of the code has other prices, so an answer tells which build it is from. The docstring of `run.py` lists them.

[Mutants](../tests/simulation/test_mutants.py) show that the properties can fail. Each one breaks the runtime in one way, such as sending a lost action again, and names the property that has to notice. Add one with every new rule for failures.

`SOMETIMES` in `run.py` lists what a search has to come across, such as a call that takes effect after the runtime has given up on it. `random --sometimes` fails if one of them never came up, because then the search proves little.

**Workers come and go.** In every third random schedule up to six more workers join at some time, and some of the workers leave. An equal one always stays, because otherwise the rest of the work would rightly wait forever. A worker that is asked to leave and has no fault of its own must end with a normal close, whether it had a job, had none, or got one that had crossed its message.

**Workers share processes.** In half of the random schedules each worker gets up to three others in its process. When one of them kills the process, all of them are lost at the same moment. In some of these schedules the code for one or two orders crashes two or three times, or always, while other orders arrive.

**Connections are slow.** Every process has one connection for all of its workers. In every third random schedule it carries only a few bytes in a millisecond and has room for 256. Whoever writes then waits until the other side has read, as at a real socket. Two sides that wait for each other would lose the connection, and the property `connected` notices that. The frames here are short, so [test_packets.py](../tests/runtime/test_packets.py) covers long ones and [test_connections.py](../tests/runtime/test_connections.py) covers real sockets.

A person takes part as well. They settle unknown outcomes from what the provider wrote down, take back an answer that turned out wrong, and retry a row twice for each cause: the kind of the failure, the function and the build.

## When a search finds something

A search shrinks what it found for five minutes. `shrink FILE` makes a schedule smaller that is still long.

1. Read the shrunk schedule. `replay FILE --journal LOG` records the session, and `mz-workflows replay LOG` prints every frame and row.
2. Decide which side is wrong. A property or the stand-in for Materialize can have a bug too. `random --healthy` checks those.
3. Move the file to `tests/simulation/regressions/`, with the broken property in its `note`. Every file there runs in the tests.

If you find a bug in another way, such as by reading the dataflow, first change the simulator so that it finds the bug too.

## Limits

The simulator trusts its [model of Materialize](../tests/simulation/materialize.py). It has no real sockets, no process death and no Java or TypeScript workers. A [check with real processes](../tests/conformance/embedded/README.md#kill-freeze-and-stop-workers) covers those with a few chosen faults and one graceful stop, and the engine tests cover the real database.

## Where it runs

- **Every push to a pull request**, unless a newer one cancels it, and every push to `main`, `ddir-runtime` or `sdk`. The saved schedules, the short ones around each fault, the mutants and ten minutes of random search. The check with real processes runs in all three languages.
- **Every night.** [nightly.yml](../.github/workflows/nightly.yml) strikes at every event, switches builds throughout every path, and searches at random for 90 minutes on each of three machines. GitHub starts it only if the file is also on the default branch.
- **Before a new DDIR server.** Set `MZ_WORKFLOWS_DDIR_SERVER` to the new binary and run the same commands.

The seeds come from the number of the CI run, so no two searches try the same schedules.
