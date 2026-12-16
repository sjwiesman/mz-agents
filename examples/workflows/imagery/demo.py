"""One idle GPU serves a small image while a larger job waits for two."""

import asyncio

from examples.sandbox import sandbox
from examples.workflows.imagery.app import app


def setup(db):
    db.execute("CREATE TABLE app.alerts(id text, incident text)")
    db.execute("CREATE TABLE app.scenes(id text, project text, scene text, devices int, max_seconds int, label text)")
    db.execute("INSERT INTO app.alerts VALUES ('west','fire-7')")


async def main():
    async with sandbox(app, setup, workers=3) as demo:

        def room():
            return dict(demo.rows("SELECT source, available FROM capacity_usage"))

        await demo.expect({"protect:west": "ready"})
        demo.db.execute("""INSERT INTO app.scenes VALUES
            ('large','land','delta',2,200,'Delta'), ('small','land','shore',1,100,'Shore')""")
        await demo.drain.wait()
        assert dict(demo.rows("SELECT owner, value FROM workflow_outputs")) == {
            "protect:west": "ready",
            "publish:small": "Shore: land/shore.tif",
        }
        assert room() == {"gpus": 1, "gpu_seconds": 550}
        print("Shore used 50 GPU seconds. Delta needs both GPUs and is waiting.", room())

        # This is a change in the upstream alert feed. The engine releases
        # the standing claim and starts the waiting job without a new scene.
        demo.db.execute("DELETE FROM app.alerts WHERE id='west'")
        results = {"publish:small": "Shore: land/shore.tif", "publish:large": "Delta: land/delta.tif"}
        await demo.expect(results)
        assert room() == {"gpus": 2, "gpu_seconds": 350}
        print("The alert cleared. Delta used 200 of its 400 reserved seconds.", room())

        demo.db.execute("UPDATE app.scenes SET label='Estuary' WHERE id='large'")
        await demo.expect({**results, "publish:large": "Estuary: land/delta.tif"})
        assert room() == {"gpus": 2, "gpu_seconds": 350}
        print("A label change reused the image and charged nothing.", room())


if __name__ == "__main__":
    asyncio.run(main())
