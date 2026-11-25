"""S1. Refund with approval. The process is `s1_refund.bpmn`.

This file is what the application around the process writes: start a case per
ticket, list the open approvals and answer one. The job handlers it uses are
the shared ones in `jobs.py`.

The reviewer's queue is the user task search over secondary storage, which the
exporter fills a little after the broker commits, so a task can appear or
disappear in the queue with a short lag. Completing a task that the process
has already withdrawn (the timer fired) is rejected by the broker.
"""

from __future__ import annotations

from dataclasses import asdict

from camunda_orchestration_sdk import (
    BusinessId,
    CamundaAsyncClient,
    ElementId,
    ProcessCreationById,
    ProcessDefinitionId,
    ProcessInstanceCreationInstructionBaseVariables,
    UserTaskCompletionRequest,
    UserTaskCompletionRequestVariables,
    UserTaskKey,
    UserTaskSearchQuery,
    UserTaskSearchQueryFilter,
    UserTaskStateExactMatch,
)

from comparisons.common.services import Ticket

PROCESS_ID = "s1_refund"


async def start_ticket(client: CamundaAsyncClient, ticket: Ticket, process_id: str = PROCESS_ID) -> str:
    """The business ID is the ticket. With business-ID uniqueness enabled on the
    cluster, a redelivered ticket is rejected with 409 while its case runs
    (https://docs.camunda.io/docs/components/concepts/process-instance-creation/)."""
    result = await client.create_process_instance(
        data=ProcessCreationById(
            process_definition_id=ProcessDefinitionId(process_id),
            business_id=BusinessId(ticket.ticket_id),
            variables=ProcessInstanceCreationInstructionBaseVariables.from_dict({"ticket": asdict(ticket)}),
        )
    )
    return result.process_instance_key


async def pending_approvals(client: CamundaAsyncClient, process_id: str = PROCESS_ID) -> list[UserTaskKey]:
    query = UserTaskSearchQueryFilter(
        process_definition_id=process_id, element_id=ElementId("approve"), state=UserTaskStateExactMatch.CREATED
    )
    result = await client.search_user_tasks(data=UserTaskSearchQuery(filter_=query))
    return [task.user_task_key for task in result.items]


async def decide(client: CamundaAsyncClient, task: UserTaskKey, approved: bool) -> None:
    await client.complete_user_task(
        task,
        data=UserTaskCompletionRequest(variables=UserTaskCompletionRequestVariables.from_dict({"approved": approved})),
    )
