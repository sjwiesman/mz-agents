"""Two incompatible loads arrive together. Exactly one goes aboard."""

import asyncio

from examples.sandbox import sandbox
from examples.workflows.trailers.app import app


def setup(db):
    db.execute("CREATE TABLE app.trailers (id text, pallets int)")
    db.execute("CREATE TABLE app.loads (id text, trailer text, cargo text, pallets int)")
    db.execute("INSERT INTO app.trailers VALUES ('T1', 10), ('T2', 10)")


async def main():
    async with sandbox(app, setup, workers=2) as demo:

        async def decided(count):
            async with asyncio.timeout(60):
                while len(rows := demo.rows("SELECT row_key, value FROM final_outputs")) < count:
                    await asyncio.sleep(0.05)
            return dict(rows)

        demo.db.execute("INSERT INTO app.loads VALUES ('milk','T1','food',4), ('bleach','T1','chemicals',4)")
        first = await decided(2)
        assert sorted(first.values()) == ["left behind", "loaded"]
        print("Both want T1", first)

        [winner] = [name for name, answer in first.items() if answer == "loaded"]
        cargo = "food" if winner == "milk" else "chemicals"
        demo.db.execute(
            "INSERT INTO app.loads VALUES ('same','T1',%s,6), ('more','T2',%s,11), ('paint','T2','chemicals',5)",
            (cargo, cargo),
        )
        # The same cargo fills T1. T2 has no room for 11 pallets and takes the paint.
        assert await decided(5) == {**first, "same": "loaded", "more": "left behind", "paint": "loaded"}
        assert demo.rows("SELECT counter_key, n FROM counter_values ORDER BY counter_key") == [
            (f"T1/{cargo}", 2),
            ("T2/chemicals", 1),
        ]
        print("Pallets left", demo.rows("SELECT pool_key, available FROM pool_balances ORDER BY pool_key"))


if __name__ == "__main__":
    asyncio.run(main())
