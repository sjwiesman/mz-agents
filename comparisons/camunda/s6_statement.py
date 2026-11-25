"""S6. Paginated accumulation. The process is `s6_statement.bpmn`.

The job returns sums, not invoices, so each completion stores two small
variables. Zeebe keeps only their current values; the 200 completions go to
the log and to secondary storage as history.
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
from comparisons.common.services import invoices


@job("fetch-invoice-page")
async def fetch_invoice_page(job: ConnectedJobContext) -> dict[str, Any]:
    v = job.variables.to_dict()
    page = await invoices.list_page(v["customer_id"], v.get("cursor"))
    totals = v.get("totals") or {}
    for invoice in page.invoices:
        totals[invoice.currency] = totals.get(invoice.currency, 0) + invoice.total_cents
    return {"cursor": page.next_cursor, "totals": totals}


async def build_statement(client: CamundaAsyncClient, customer_id: str, month: str) -> str:
    """With business-ID uniqueness enabled, a second request for the same
    statement is rejected while the first runs. After it completes, nothing
    stops a second statement; that needs a record outside Zeebe."""
    result = await client.create_process_instance(
        data=ProcessCreationById(
            process_definition_id=ProcessDefinitionId("s6_statement"),
            business_id=BusinessId(f"statement:{customer_id}:{month}"),
            variables=ProcessInstanceCreationInstructionBaseVariables.from_dict(
                {"customer_id": customer_id, "month": month}
            ),
        )
    )
    return result.process_instance_key
