"""Clear loads that allow a transfer. A seal does not."""

import json

from mz_workflows.agents import Reply, Request
from mz_workflows.agents.testing import answer


def reply(request: Request) -> Reply:
    terms = json.loads(request.prompt)
    assert set(terms) == {"shipping_instructions", "carrier_service"}
    if "seal" in terms["shipping_instructions"]:
        return answer(disposition="conflict", reason="Transfer breaks the original seal")
    return answer(disposition="compatible", reason="Pallet transfer allowed")
