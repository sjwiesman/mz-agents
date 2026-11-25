"""Deployment and job workers for every scenario.

Run with ``python -m comparisons.camunda.worker``. The client reads
``CAMUNDA_REST_ADDRESS`` (and credentials, if any) from the environment.

Deploying is part of the application here so the processes and the workers
that serve them ship together. Each deployment of a changed file creates a new
version of that process; instances already running stay on the version they
started on (https://docs.camunda.io/docs/components/best-practices/operations/versioning-process-definitions/).
`s8_rollout.bpmn` is left out: it is a new version of `s1_refund` that an
operator deploys and migrates to (see `s8_rollout.py`).
"""

from __future__ import annotations

import asyncio
from pathlib import Path

from camunda_orchestration_sdk import CamundaAsyncClient, WorkerConfig

from comparisons.camunda import (  # noqa: F401  (importing registers the scenarios' job handlers)
    s1_refund,
    s2_chargeback,
    s3_delivery_wait,
    s4_shared_review,
    s5_agent_loop,
    s6_statement,
    s7_trip_saga,
    s8_rollout,
)
from comparisons.camunda.jobs import HANDLERS

HERE = Path(__file__).parent
BPMN = [p for p in sorted(HERE.glob("*.bpmn")) if p.name != "s8_rollout.bpmn"]


async def deploy(client: CamundaAsyncClient) -> None:
    await client.deploy_resources_from_files(BPMN)


def start_workers(client: CamundaAsyncClient, long_poll_ms: int = 10_000) -> None:
    for job_type, (handler, timeout_ms) in HANDLERS.items():
        client.create_job_worker(
            WorkerConfig(
                job_type=job_type, job_timeout_milliseconds=timeout_ms, request_timeout_milliseconds=long_poll_ms
            ),
            handler,
            execution_strategy="async",
        )


async def main() -> None:
    async with CamundaAsyncClient() as client:
        await deploy(client)
        start_workers(client)
        await client.run_workers()


if __name__ == "__main__":
    asyncio.run(main())
