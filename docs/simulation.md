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
uv run python -m tests.simulation.search random -s 600     # random schedules for ten minutes
uv run python -m tests.simulation.search random --healthy  # the same workloads without a fault
uv run python -m tests.simulation.search replay FILE       # one saved schedule
```

A search prints which interesting things it reached, such as a worker that died after its call took effect. Then it shrinks one failure of each kind and saves it under `tests/simulation/found/`. A property that never fails in a search that never reached anything says nothing.

## Faults

| Fault | What it does | What the runtime sees |
| --- | --- | --- |
| `kill` | The process ends and never continues | A closed connection, at once or later |
| `cut` | The connection ends. The process goes on, and its call takes effect later | The same |
| `stall` | The process stops for a while with its connection open | Silence |
| `garbage`, `empty`, `truncate`, `repeat`, `previous` | One frame is wrong, or one too many | A bad frame |
| A mood | User code raises, refuses, hangs, cannot tell, returns a wrong value or answers late | Whatever the SDK makes of it |

A fault strikes at the nth frame sent or received, just before or after a provider call takes effect, or at a time. Several faults can strike in one run.

## Properties

The [application](../tests/simulation/shop.py) has a path for each kind of request. Its provider writes down what really happened. The [properties](../tests/simulation/run.py) use that record, the rows and the public views. They never ask the engine what it thinks should be true. They hold at every commit, or once the faults have stopped and the work is done. The docstring of `run.py` lists them.

## When a search finds something

1. Read the shrunk schedule. `replay FILE --journal LOG` records the session, and `mz-workflows replay LOG` prints every frame and row.
2. Decide which side is wrong. A property or the stand-in for Materialize can have a bug too. `random --healthy` checks those.
3. Move the file to `tests/simulation/regressions/`, with the broken property in its `note`. Every file there runs in the tests.

## Limits

The simulator trusts its [model of Materialize](../tests/simulation/materialize.py). It has no real sockets, no process death and no Java or TypeScript workers. The engine tests cover the real database, and [conformance](../tests/conformance/) covers the other languages.
