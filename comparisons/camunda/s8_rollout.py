"""S8. The refund rule changes while 1,000 cases wait on approval.

The author writes `s8_rollout.bpmn`, version 2 of `s1_refund`, and the job
below. New cases start on version 2 and its gateway applies the gold rule. A
waiting case has passed that gateway, and in Zeebe a running instance stays on
the version it started on, so the operator moves it:

1. Deploy version 2.
2. Migrate every active instance of version 1 to version 2, mapping each element
   to the element with the same ID, the approval's timer boundary included. A
   mapped timer keeps its due date; a task migrated without its timer gets a new
   timer of the full four hours
   (https://docs.camunda.io/docs/components/concepts/process-instance-migration/).
   The user task, its key and any answer already given are kept. Migration
   opens the subscriptions version 2 adds: the signal event subprocess and the
   conditional boundary on the approval.
3. When the migration batch has finished, broadcast the signal
   `tier_rule_changed`. Each case loads its customer's tier; the conditional
   boundary withdraws the approval of a gold case now under its limit and
   takes it to the refund. Any other case keeps waiting on the same task.

The model is not asked again: `remedy` is a variable, and migration does not
re-run completed elements. The signal must not go out before step 2 is done,
or the cases still on version 1, which have no subscription, never hear it.

Nothing previews what the rule will decide. Operate's migration dialog shows
the mapping and how many instances will move, not what they will do on
version 2. Camunda's documentation recommends rehearsing on a non-production
cluster or with Camunda Process Test.

`roll_out` is what the operator runs, here as a script against the REST API;
in Operate it is a deploy, the Migrate dialog, and the signal from any client.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

from camunda_orchestration_sdk import (
    BatchOperationStateEnum,
    CamundaAsyncClient,
    ConnectedJobContext,
    ElementId,
    MigrateProcessInstanceMappingInstruction,
    ProcessDefinitionSearchQuery,
    ProcessDefinitionSearchQueryFilter,
    ProcessInstanceCancellationBatchOperationRequestFilter,
    ProcessInstanceMigrationBatchOperationRequest,
    ProcessInstanceMigrationBatchOperationRequestMigrationPlan,
    SignalBroadcastRequest,
)

from comparisons.camunda.jobs import job
from comparisons.common.services import db

BPMN = Path(__file__).with_name("s8_rollout.bpmn")
# Every element of version 1 a case can be waiting in. `deadline` must be
# listed, or the four hours restart.
SAME_IDS = ["load", "decide", "limit", "approve", "deadline", "refund", "mail_refunded", "mail_declined", "mail_reply"]
DONE = {BatchOperationStateEnum.COMPLETED, BatchOperationStateEnum.PARTIALLY_COMPLETED, BatchOperationStateEnum.FAILED}


@job("load-customer-tier")
async def load_customer_tier(job: ConnectedJobContext) -> dict[str, Any]:
    return {"customer_tier": await db.customer_tier(job.variables.to_dict()["ticket"]["customer_id"]) or "standard"}


async def roll_out(client: CamundaAsyncClient) -> list[Any]:
    deployment = await client.deploy_resources_from_files([BPMN])
    target = deployment.processes[0].process_definition_key
    definitions = await client.search_process_definitions(
        data=ProcessDefinitionSearchQuery(filter_=ProcessDefinitionSearchQueryFilter(process_definition_id="s1_refund"))
    )
    plan = ProcessInstanceMigrationBatchOperationRequestMigrationPlan(
        target_process_definition_key=target,
        mapping_instructions=[
            MigrateProcessInstanceMappingInstruction(source_element_id=ElementId(i), target_element_id=ElementId(i))
            for i in SAME_IDS
        ],
    )
    batches = []
    for old in (d.process_definition_key for d in definitions.items if d.process_definition_key != target):
        created = await client.migrate_process_instances_batch_operation(
            data=ProcessInstanceMigrationBatchOperationRequest(
                filter_=ProcessInstanceCancellationBatchOperationRequestFilter(process_definition_key=old),
                migration_plan=plan,
            )
        )
        while (batch := await client.get_batch_operation(created.batch_operation_key)).state not in DONE:
            await asyncio.sleep(1)
        batches.append(batch)
    await client.broadcast_signal(data=SignalBroadcastRequest(signal_name="tier_rule_changed"))
    return batches
