"""Run scripted providers against a real runtime. Switch languages after every assignment."""

import asyncio
import signal
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from mz_workflows_contracts import application_id
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import VERSION
from tests.conformance.embedded.check import START, STEP, scratch
from tests.conformance.embedded.mixed import Host, Job, launched, relay, until
from tests.conformance.embedded.paired import paired
from tests.conformance.standalone.check import RUNTIME

OUTPUT = "SELECT workflow, value FROM mw.workflow_outputs WHERE row_key = 'A' ORDER BY workflow"


async def check(example: str, expected: list[tuple[str, Any]]) -> None:
    with TemporaryDirectory() as folder, scratch() as (db, url):
        artifact = Path(folder) / "app.pb"
        db.execute("CREATE TABLE app.cases (id text)")
        db.execute("INSERT INTO app.cases VALUES ('A')")
        db.execute("INSERT INTO app.orders VALUES ('A', 'West')")
        jobs: list[Job] = []
        async with paired(example.lower(), example, export=artifact) as (python, java):
            subprocess.run([*RUNTIME, "install", str(artifact), "--url", url], check=True, timeout=START)
            hello = pb.Hello(version=VERSION, manifest=application_id(artifact.read_bytes()))
            raw = pb.Frame(hello=hello).SerializeToString()
            hosts = [Host("python", python, raw), Host("java", java, raw)]
            command = [*RUNTIME, "run", "--port", "0", "--workers", "1", "--url", url]
            async with launched(*command, stdout=asyncio.subprocess.PIPE) as runtime:
                assert runtime.stdout
                address = (await runtime.stdout.readline()).decode().strip()
                assert address.startswith("ws://")
                async with asyncio.TaskGroup() as group:
                    group.create_task(relay(address, hosts, jobs, alternate=True))
                    await until(lambda: db.execute(OUTPUT).fetchall() == expected, {"runtime": runtime}, START, example)
                    runtime.send_signal(signal.SIGINT)
                    async with asyncio.timeout(STEP):
                        await runtime.wait()
        trace = [(job.host, job.work, job.outcome) for job in jobs]
        print(f"{example} assignments {trace}", flush=True)
        assert {job.host for job in jobs} == {"python", "java"}
        actions = [job.work for job in jobs if job.request.HasField("act")]
        if example == "Returns":
            assert actions == ["pick", "send", "pick$compensate"], trace
        else:
            assert not actions
            assert sum(job.work == "desk" for job in jobs) == 2
            assert not db.execute("SELECT * FROM mw.operation_history").fetchall()


if __name__ == "__main__":
    compensated = {"status": "compensated", "failed_action": "send", "reason": "closed"}
    asyncio.run(check("Returns", [("count", 3), ("pack", compensated)]))
    asyncio.run(check("Advice", [("advise", "check")]))
