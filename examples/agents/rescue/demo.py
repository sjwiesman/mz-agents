"""Two parcels go missing and one warehouse has one replacement. Then a parcel turns up."""

import asyncio
import json
from collections import Counter

from examples.agents.rescue.app import app
from examples.sandbox import sandbox


def setup(db):
    db.execute("CREATE TABLE app.late_orders (id text, sku text, tracking text, warehouses text)")
    db.execute("CREATE INDEX ON app.late_orders (id)")
    db.execute("CREATE TABLE app.latest_scans (tracking text, note text)")
    db.execute("CREATE INDEX ON app.latest_scans (tracking)")
    db.execute("CREATE TABLE app.stock (shelf text, units bigint)")
    db.execute("CREATE INDEX ON app.stock (shelf)")
    db.execute("INSERT INTO app.stock VALUES ('east/lamp', 0), ('west/lamp', 1)")
    db.execute("INSERT INTO app.latest_scans VALUES ('T1', 'We cannot find it'), ('T2', 'We cannot find it')")


async def main():
    async with sandbox(app, setup) as demo:
        known = Counter()

        async def outcomes():
            return {key.split(":")[1]: run["output"]["outcome"] for key, run in (await demo.outputs()).items()}

        def turns():
            """How often each agent asked the model since the last look."""
            seen = Counter(json.loads(asked)[0]["agent"] for (asked,) in demo.rows("SELECT target FROM answer_heads"))
            new = seen - known
            known.update(new)
            return dict(new)

        def held():
            rows = demo.rows("SELECT subkey FROM confirmed WHERE action = 'reserve' AND target IS NOT NULL")
            return [key for (key,) in rows]

        demo.db.execute("INSERT INTO app.late_orders VALUES ('O1', 'lamp', 'T1', 'east, west')")
        assert await outcomes() == {"O1": "replacement held"}
        assert held() == ["O1/west"] and turns() == {"lead": 4, "tracer": 2, "replacer": 3}
        print("East had none, so the replacer held one in west. The lead heard only where it is.")

        demo.db.execute("INSERT INTO app.late_orders VALUES ('O2', 'lamp', 'T2', 'east, west')")
        assert await outcomes() == {"O1": "replacement held", "O2": "needs a person"}
        assert held() == ["O1/west"] and turns() == {"lead": 3, "tracer": 2, "replacer": 3}
        print("There is no second one, so O2 needs a person.")

        demo.db.execute("UPDATE app.latest_scans SET note = 'We still cannot find it' WHERE tracking = 'T1'")
        await outcomes()
        assert held() == ["O1/west"] and turns() == {"tracer": 1}
        print("A new scan says the same. The tracer read it again, and nobody asked the lead.")

        demo.db.execute("UPDATE app.latest_scans SET note = 'Out for delivery' WHERE tracking = 'T1'")
        assert await outcomes() == {"O1": "on its way", "O2": "replacement held"}
        assert held() == ["O2/west"] and turns() == {"tracer": 1, "lead": 4, "replacer": 1}
        print("T1 turned up. Its replacement went back, and the replacer of O2 resumed and took it.")

        history = demo.rows("SELECT subkey FROM operation_history WHERE action = 'send' ORDER BY subkey")
        assert history == [("O1/on its way",), ("O1/replacement held",), ("O2/replacement held",)]


if __name__ == "__main__":
    asyncio.run(main())
