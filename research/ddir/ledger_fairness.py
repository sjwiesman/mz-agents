"""Compare how long large and small requests wait under each reservation policy."""

from random import Random

from .probes import summary
from .test_ledger import Serial, drive

CUTS, LENGTH = 3000, 10


def workload(options):
    """Small calls keep a pool of 100 mostly busy. A request for 80 arrives every 150 cuts."""
    rng, work, sizes = Random(4), [], {}
    for t in range(1, CUTS + 1000):
        batch = [("small", 10)] * sum(rng.random() < 0.28 for _ in range(3))
        if t % 150 == 100:
            batch.append(("large", 80))
        for i, (kind, units) in enumerate(batch):
            name = f"{t:05}/{i}/{kind}"
            sizes[name] = t, units
            work.append((t, name, {"A": units}, LENGTH, options))
    return work, sizes


def main():
    print("Cuts waited, as p50, p95 and max. Each request runs for 10 cuts.")
    print("reserve_after_ms  large_wait  small_wait  pool_in_use")
    for after in (None, 100, 30, 0):
        work, sizes = workload({"reserve_after_ms": after})
        granted = drive(Serial(), work, CUTS + 1000)
        # The pool stays busy past the last request measured, so every wait is complete.
        columns = []
        for kind in ("large", "small"):
            waits = [granted[k] - t for k, (t, _) in sizes.items() if kind in k and t < CUTS]
            columns.append((*summary(waits), max(waits)))
        used = sum(sizes[k][1] * max(0, min(CUTS, at + LENGTH) - at) for k, at in granted.items()) / CUTS
        print(after, *columns, f"{used:.0f}%")


if __name__ == "__main__":
    main()
