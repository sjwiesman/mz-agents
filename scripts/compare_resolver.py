"""Feed identical epoch batches to DDIR and the SQL resolver in the Git baseline."""

import asyncio
import subprocess
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory

from psycopg import sql

from mz_workflows.runtime.server import Update, pulse, server
from research.ddir.probes import GENERAL
from tests.conftest import MZ_URL
from tests.reference.db import scratch


async def compare(db):
    async with server(GENERAL, ("accesses",), 4) as ddir:
        rng = Random(713)
        count = loss = 0
        for e in range(1, 101):
            changes = []
            accesses = []
            ids = []
            for t in range(1, rng.randrange(1, 18)):
                keys = rng.sample(range(1, 21), rng.randint(1, 4))
                writes = set(keys[: rng.randint(1, len(keys))])
                ticket = f"{e:03d}.{t:02d}"
                ids.append((ticket, e))
                for k in keys:
                    seen = rng.choice([0, e - 1, e - 1, e - 1, rng.randrange(e)])
                    changes.extend(pulse("accesses", (t, ("key", str(k)), int(k in writes)), (seen, e, str(t)), e))
                    accesses.append((ticket, seen, "key", str(k), k in writes, str(t), None))
            rng.shuffle(changes)
            with db.transaction():
                for table, records in [("accesses", accesses), ("assignments", [*ids, (None, e)])]:
                    if records:
                        stmt = sql.SQL("INSERT INTO {} VALUES ").format(sql.Identifier(table))
                        values = sql.SQL("({})").format(sql.SQL(",").join(sql.Placeholder() for _ in records[0]))
                        db.execute(
                            stmt + sql.SQL(",").join([values] * len(records)), [v for record in records for v in record]
                        )
            await ddir.advance(changes)
            rejected = {
                Update(int(t.split(".")[1]))
                for t, ok in db.execute("SELECT ticket,accepted FROM decisions WHERE epoch=%s", (e,))
                if not ok
            }
            heads = {Update((s, k), (v, val)) for s, k, val, v in db.execute("SELECT scope,k,val,epoch FROM heads")}
            assert set(await ddir.peek("retry", e)) == rejected
            assert set(await ddir.peek("current", e)) == heads
            count += len(ids)
            loss += len(rejected)
        print(f"100 epochs, {count} tickets, {loss} retries. All heads and verdicts match SQL.")


def main():
    with TemporaryDirectory() as tmp:
        p = Path(tmp) / "prefix.sql"
        baseline = "a63416b7f4b2678349b2f11915764d234c78bd30:src/mz_workflows/runtime/sql/prefix.sql"
        p.write_bytes(subprocess.check_output(["git", "show", baseline]))
        with scratch(MZ_URL, str(p)) as db:
            asyncio.run(compare(db))


if __name__ == "__main__":
    main()
