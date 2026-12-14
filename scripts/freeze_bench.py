"""Time uncontended local copies from a ready hint to a visible answer."""

import asyncio
import json
from time import perf_counter

from mz_workflows.runtime import cycle
from tests.conftest import MZ_URL
from tests.engine.test_freezes import experiment
from tests.reference import freezes

MODES = ("installed", "shared", "combined")


async def measure(t, owner, mode):
    resource = t.resource(owner)
    combined = mode == "combined"
    start = perf_counter()
    if combined:
        request = await freezes.propose(t.writer, owner, resource)
    else:
        request = await cycle.reserve(t.writer, owner, resource)
    assert request
    transactions = [request]
    await freezes.stamp(t.writer, await t.stage(request), recheck=combined)
    if not combined:
        if mode == "shared":
            outcome = await freezes.copy(t.writer, request.ticket)
        else:
            reply = await cycle.deliver(t.writer, t.socket, t.app, request.ticket)
            assert reply
            outcome = cycle.settle(reply)
        transactions.append(outcome)
        await freezes.stamp(t.writer, await t.stage(outcome), recheck=False)
    [(kind, status)] = t.rows("SELECT kind,status FROM operations WHERE operation=%s", request.ticket)
    elapsed = perf_counter() - start
    assert status == "result"
    return dict(
        mode=mode,
        kind=kind,
        proposals=len(transactions),
        accesses=sum(len(list(p.rows())) for p in transactions),
        ms=round(1000 * elapsed, 2),
    )


async def main():
    # Rotate first position and interleave both kinds to avoid measuring
    # one variant exclusively in the largest tail. The eighteen initial
    # holds fit the setup budget of twenty, including the three warmups.
    async with experiment(MZ_URL) as t:
        keys = [f"{i}-{mode}" for i in range(6) for mode in MODES]
        await t.orders(*keys)
        await t.holds(*keys)
        charges = t.rows("SELECT count(*) FROM charges")
        for i in range(6):
            offset = i % len(MODES)
            for mode in MODES[offset:] + MODES[:offset]:
                for fn in ("checkout", "manage"):
                    result = await measure(t, f"{fn}:{i}-{mode}", mode)
                    print(json.dumps(dict(round=i, **result)), flush=True)
        assert t.rows("SELECT count(*) FROM charges") == charges
        assert len(t.events) == len(keys)
        assert t.rows("SELECT count(*) FROM step_values") == [(len(keys),)]
        assert t.rows("SELECT count(*) FROM confirmed WHERE kind='promote'") == [(len(keys),)]


if __name__ == "__main__":
    asyncio.run(main())
