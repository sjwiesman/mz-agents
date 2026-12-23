"""Three hosts fail in a cluster that can spare one."""

import asyncio

from examples.agents.oncall.app import app
from examples.sandbox import sandbox


def setup(db):
    db.execute("CREATE TABLE app.health (host text, cluster text, symptom text)")
    db.execute("CREATE VIEW app.alerts AS SELECT * FROM app.health WHERE symptom <> 'ok'")
    db.execute("CREATE INDEX ON app.alerts (host)")
    db.execute("CREATE TABLE app.clusters (cluster text, may_drain bigint)")
    db.execute("CREATE INDEX ON app.clusters (cluster)")
    db.execute("CREATE TABLE app.latest_deploys (host text, version text, minutes_ago int)")
    db.execute("CREATE INDEX ON app.latest_deploys (host)")
    db.execute("INSERT INTO app.clusters VALUES ('web', 1)")
    db.execute("INSERT INTO app.latest_deploys VALUES ('web-1', 'v42', 12), ('web-2', 'v41', 9000)")


async def main():
    async with sandbox(app, setup) as demo:

        async def reports():
            return {key.split(":")[1]: run["output"] for key, run in (await demo.outputs()).items()}

        def standing(action):
            rows = demo.rows("SELECT action, subkey FROM confirmed WHERE target IS NOT NULL ORDER BY subkey")
            return [key for name, key in rows if name == action]

        demo.db.execute("INSERT INTO app.health VALUES ('web-1', 'web', '5xx rate 30%')")
        assert await reports() == {"web-1": {"cause": "deploy of v42", "drained": True}}
        assert standing("drain") == ["web-1"] and not standing("page")

        demo.db.execute("INSERT INTO app.health VALUES ('web-2', 'web', 'disk errors')")
        assert (await reports())["web-2"] == {"cause": "hardware", "drained": False}
        assert standing("drain") == ["web-1"] and standing("page") == ["web-2"]
        print("The cluster can spare one host. A person hears about the second.")

        before = demo.rows("SELECT count(*) FROM answer_heads")
        demo.db.execute("UPDATE app.latest_deploys SET minutes_ago = 13 WHERE host = 'web-1'")
        await reports()
        [(after,)] = demo.rows("SELECT count(*) FROM answer_heads")
        assert after == before[0][0] + 2 and standing("drain") == ["web-1"]
        print("A tool result changed. The agent read it again and kept the same drain.")

        demo.db.execute("UPDATE app.health SET symptom = 'ok' WHERE host = 'web-1'")
        assert await reports() == {"web-2": {"cause": "hardware", "drained": True}}
        assert standing("drain") == ["web-2"]
        print("web-1 recovered and went back into service. That made room to drain web-2.")

        demo.db.execute("DELETE FROM app.health")
        assert await reports() == {} and not standing("drain")
        history = demo.rows("SELECT subkey FROM operation_history WHERE action = 'page'")
        assert history == [("web-2",)]
        print("Everything is back in service after one page.")


if __name__ == "__main__":
    asyncio.run(main())
