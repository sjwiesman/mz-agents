"""Hold one read pin while a fixed set of proof keys changes, then release it."""

import asyncio

from mz_workflows_runtime.codec import Update
from mz_workflows_runtime.engine import INPUTS, LOOKUPS, TAILS, program
from mz_workflows_runtime.inputs import CallEnd, EndSite, Handle, Question
from mz_workflows_runtime.server import ServerError, pulse, server
from scripts.compare_runtime import resident_kib


async def main():
    async with server(program(1), INPUTS) as db:
        # Each source change assigns a new root. Finish at the next cut
        # with no mirror or provider history in the measurement.
        owner = ("quote", "a")
        question = Question.ROOT("quote")
        key = ("orders", "a")
        rows = [("slots", Update(1)), ("bindings", Update("orders", ("quote", "@quote")))]
        for turn in range(1, 2001):
            epoch = turn * 2
            value = str(turn)
            if turn > 1:
                rows.append(("rows", Update(key, str(turn - 1), -1)))
            rows.append(("rows", Update(key, value)))
            pin = await db.advance(rows)
            assignment = (1, pin)
            end = EndSite(question, CallEnd.RETURNED(value), 0)
            await db.stage([("end", Update(assignment, (1, Handle.ROOT_HANDLE(), end)))])
            await db.advance(pulse("finish", assignment, (1, 1), epoch))
            rows = []
            floor = 200 if 100 <= turn <= 1000 else epoch
            trims = [f"trim mw::{name} {epoch}" for name in (*TAILS, "witnesses")]
            trims.extend(f"trim mw::{name} {floor}" for name in LOOKUPS)
            await db.request("\n".join(["open", *trims, "shut"]))
            if turn in (100, 500, 1000, 1001, 1500, 2000):
                assert await db.peek("live", epoch) == [Update(owner, value)]
                assert len(await db.peek("witnesses", epoch)) == 1
                assert await db.peek("rows", floor, key) == [Update(key, (0, str(floor // 2)))]
                print(turn, floor // 2, resident_kib(), flush=True)
            if turn == 1001:
                try:
                    await db.peek("rows", 200, key)
                except ServerError as exc:
                    assert "read floor" in str(exc)
                else:
                    raise AssertionError("the pin remained readable after trim")


if __name__ == "__main__":
    asyncio.run(main())
