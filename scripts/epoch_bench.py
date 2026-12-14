"""Measure two simultaneous producers through the closed-epoch SQL reference."""

import json
import os
from concurrent.futures import ThreadPoolExecutor
from statistics import median
from time import perf_counter

import psycopg

from mz_workflows.cli import DEFAULT_URL
from tests.reference.db import insert, scratch


def submit(db, epoch, lane, rows):
    with db.transaction():
        insert(db, "proposals", [(epoch, lane, *row) for row in rows])
        insert(db, "seals", [(epoch, lane)])


def main():
    url = os.getenv("MZ_URL", DEFAULT_URL)
    with scratch(url, "occ.sql") as a, psycopg.connect(url, dbname=a.info.dbname, autocommit=True) as b:
        [(cluster,)] = a.execute("SHOW CLUSTER").fetchall()
        epoch = 0
        with ThreadPoolExecutor(max_workers=2) as pool:
            for count, spread in ((16, 16), (128, 128), (128, 16), (128, 1)):
                samples = []
                for _ in range(4):
                    epoch += 1
                    rows = [(i, f"{epoch}/{i % spread}", None, str(i), True) for i in range(count)]
                    start = perf_counter()
                    left = pool.submit(submit, a, epoch, 1, rows[::2])
                    right = pool.submit(submit, b, epoch, 2, rows[1::2])
                    left.result()
                    right.result()
                    [(accepted,)] = a.execute("SELECT count(*) FROM finalized WHERE epoch=%s", (epoch,)).fetchall()
                    samples.append(round(1000 * (perf_counter() - start), 1))
                    assert accepted == spread, (epoch, accepted, spread)
                print(
                    json.dumps(
                        dict(
                            cluster=cluster,
                            proposals=count,
                            keys=spread,
                            accepted=accepted,
                            median_ms=median(samples[1:]),
                            samples_ms=samples,
                        )
                    ),
                    flush=True,
                )


if __name__ == "__main__":
    main()
