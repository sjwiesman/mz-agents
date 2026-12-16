"""Hold one read pin while a fixed set of proof keys changes, then release it."""

import asyncio

from mz_workflows.ddir.codec import Update
from mz_workflows.ddir.engine import INPUTS, LOOKUPS, PROGRAM, TAILS
from mz_workflows.ddir.server import ServerError, pulse, server
from scripts.compare_runtime import resident_kib


async def main():
    async with server(PROGRAM, INPUTS) as db:
        # Feed verified root shapes directly. No worker, mirror or business
        # history contributes to the memory measurement.
        owner = ("quote", "a")
        question = ("quote", "")
        key = ("orders", "a")
        rows = [("bindings", Update("orders", ("quote", "@quote")))]
        for epoch in range(1, 2001):
            value = str(epoch)
            if epoch > 1:
                rows.append(("rows", Update(key, str(epoch - 1), -1)))
            rows.append(("rows", Update(key, value)))
            rows.extend(pulse("accesses", (1, owner, 1), (epoch - 1, epoch, value), epoch))
            rows.extend(pulse("returns", 1, (question, (value, 0, 0)), epoch))
            rows.extend(pulse("evidence", 1, (question, (-1, *key, value, 0)), epoch))
            rows.extend(pulse("tick", (), epoch, epoch))
            await db.advance(rows)
            rows = []
            floor = 100 if 100 <= epoch <= 1000 else epoch
            trims = [f"trim mw::{name} {epoch}" for name in (*TAILS, "current", "retry", "witnesses")]
            trims.extend(f"trim mw::{name} {floor}" for name in LOOKUPS)
            await db.request("\n".join(["open", *trims, "shut"]))
            if epoch in (100, 500, 1000, 1001, 1500, 2000):
                assert await db.peek("live", epoch) == [Update(owner, value)]
                assert len(await db.peek("witnesses", epoch)) == 1
                assert len(await db.peek("current", epoch)) == 1
                assert await db.peek("rows", floor, key) == [Update(key, str(floor))]
                print(epoch, floor, resident_kib(), flush=True)
            if epoch == 1001:
                try:
                    await db.peek("rows", 100, key)
                except ServerError as exc:
                    assert "read floor" in str(exc)
                else:
                    raise AssertionError("the pin remained readable after trim")


if __name__ == "__main__":
    asyncio.run(main())
