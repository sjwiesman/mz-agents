"""S3 and S3c. Reship, then wait for delivery. The processes are
`s3_delivery_wait.bpmn` (polling) and `s3c_delivery_wait.bpmn` (change data
capture). Both use `reship`. Only the polling version uses `check-delivered`.

Cost per waiting case in S3: a timer and, every 15 minutes, one job and one
read, about 670 over 7 days. Zeebe keeps only the current state of a case, so
the loop does not grow the broker's state, but every iteration is written to
the log and exported to secondary storage as history (about ten records each).
In S3c a waiting case is one message subscription and one timer.
"""

from __future__ import annotations

from typing import Any

from camunda_orchestration_sdk import (
    BusinessId,
    CamundaAsyncClient,
    ConnectedJobContext,
    ProcessCreationById,
    ProcessDefinitionId,
    ProcessInstanceCreationInstructionBaseVariables,
)

from comparisons.camunda.jobs import job
from comparisons.common.services import carrier, db


@job("reship")
async def reship(job: ConnectedJobContext) -> dict[str, Any]:
    v = job.variables.to_dict()
    return {"tracking_no": await carrier.reship(v["order_id"], v["reship_key"])}


@job("check-delivered")
async def check_delivered(job: ConnectedJobContext) -> dict[str, Any]:
    return {"delivered": await db.shipment_status(job.variables.to_dict()["tracking_no"]) == "delivered"}


async def start_reship(
    client: CamundaAsyncClient, ticket_id: str, order_id: str, customer_id: str, process_id: str = "s3_delivery_wait"
) -> str:
    variables = {"ticket_id": ticket_id, "order_id": order_id, "customer_id": customer_id}
    result = await client.create_process_instance(
        data=ProcessCreationById(
            process_definition_id=ProcessDefinitionId(process_id),
            business_id=BusinessId(f"reship:{ticket_id}"),
            variables=ProcessInstanceCreationInstructionBaseVariables.from_dict(variables),
        )
    )
    return result.process_instance_key
