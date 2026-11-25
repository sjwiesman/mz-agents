"""S7. Saga across three bookings. The process is `s7_trip_saga.bpmn`.

The saga itself is the BPMN: compensation boundaries, cancel handlers, and an
error event subprocess that compensates newest first. Python books and
cancels. A refusal becomes the BPMN error BOOKING_FAILED; any other exception
fails the job, which Zeebe retries and then turns into an incident.
"""

from __future__ import annotations

from typing import Any

from camunda_orchestration_sdk import ConnectedJobContext, JobError

from comparisons.camunda.jobs import job
from comparisons.common.services import PermanentFailure, travel

STEPS = ("flight", "hotel", "car")


def register(step: str) -> None:
    @job(f"book-{step}")
    async def book(job: ConnectedJobContext) -> dict[str, Any]:
        trip_id = job.variables.to_dict()["trip_id"]
        try:
            return {f"{step}_ref": await getattr(travel, f"book_{step}")(trip_id, f"{trip_id}:book:{step}")}
        except PermanentFailure as err:
            raise JobError("BOOKING_FAILED", str(err)) from err

    @job(f"cancel-{step}")
    async def cancel(job: ConnectedJobContext) -> None:
        v = job.variables.to_dict()
        await getattr(travel, f"cancel_{step}")(v[f"{step}_ref"], f"{v['trip_id']}:cancel:{step}")


for name in STEPS:
    register(name)
