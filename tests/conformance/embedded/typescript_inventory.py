"""Create, change and delete an order that a TypeScript worker holds inventory for.

The worker is sdk-typescript/consumer/inventory.ts, compiled against the installed npm package. It rejects a
receipt that is not the latest one. sdk-typescript/consumer/check.sh builds both arguments and runs this.

    uv run --locked python -m tests.conformance.embedded.typescript_inventory INVENTORY_JS ARTIFACT
"""

import argparse
import asyncio
import signal
import subprocess
from pathlib import Path

from tests.conformance.embedded.check import START, STEP, scratch
from tests.conformance.embedded.live_providers import State, reach
from tests.conformance.embedded.mixed import launched
from tests.conformance.standalone.check import OUTPUT, RUNTIME, running

HISTORY = """
    SELECT owner, action, subkey, kind, target, previous, result, status
    FROM mw.operation_history ORDER BY epoch
"""
OPERATIONS = "SELECT count(*), count(DISTINCT operation) FROM mw.operation_history"

THREE = '{"id":"A","quantity":3}'
FIVE = '{"id":"A","quantity":5}'
HELD = "held A/3"
# The update builds its receipt from the one that it gets.
CHANGED = "held A/3 > A/5"

# The target, the previous target and the result of each operation. An undo has no target and returns null.
OPERATION_ROWS = [
    ("ship:A", "reserve", "A", "maintain", target, previous, result, "result")
    for target, previous, result in (
        (THREE, None, f'"{HELD}"'),
        (FIVE, THREE, f'"{CHANGED}"'),
        (None, FIVE, "null"),
    )
]
CREATED: State = {OUTPUT: [("A", HELD)], HISTORY: OPERATION_ROWS[:1]}
UPDATED: State = {OUTPUT: [("A", CHANGED)], HISTORY: OPERATION_ROWS[:2]}
DELETED: State = {OUTPUT: [], HISTORY: OPERATION_ROWS, OPERATIONS: [(3, 3)]}


async def check(consumer: Path, artifact: Path) -> None:
    task = asyncio.current_task()
    assert task
    # A terminated check still drops its database and stops its processes, as an interrupted one does.
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, task.cancel)
    with scratch() as (db, url):
        db.execute("CREATE TABLE app.inventory (id text, quantity int)")
        db.execute("INSERT INTO app.inventory VALUES ('A', 3)")
        subprocess.run([*RUNTIME, "install", str(artifact), "--url", url], check=True, timeout=60)
        async with (
            asyncio.timeout(START + 4 * STEP),
            running(url) as (address, runtime),
            launched("node", str(consumer), str(artifact), address) as worker,
        ):
            await reach(db, runtime, "created order", CREATED)
            db.execute("UPDATE app.inventory SET quantity = 5 WHERE id = 'A'")
            await reach(db, runtime, "changed order", UPDATED)
            db.execute("DELETE FROM app.inventory WHERE id = 'A'")
            await reach(db, runtime, "deleted order", DELETED)
            assert worker.returncode is None, "the worker left before the runtime closed the connection"
            # An interrupt lets the runtime close its connections, with code 1001. SIGTERM would drop them.
            runtime.send_signal(signal.SIGINT)
            async with asyncio.timeout(STEP):
                status = await worker.wait()
                await runtime.wait()
    assert status == 0, f"the worker exited with status {status} after the runtime shut down"


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="tests.conformance.embedded.typescript_inventory", description=__doc__.splitlines()[0]
    )
    parser.add_argument("consumer", type=Path, help="The compiled inventory.js")
    parser.add_argument("artifact", type=Path, help="The artifact that it exported")
    opts = parser.parse_args()
    # The worker runs from the root of the repository.
    asyncio.run(check(opts.consumer.resolve(strict=True), opts.artifact.resolve(strict=True)))
    print("typescript inventory: ok")


if __name__ == "__main__":
    main()
