"""Read the settled documents from a remittance note."""

from mz_workflows.agents import Reply, Request
from mz_workflows.agents.testing import answer


def reply(request: Request) -> Reply:
    assert "INV-489 deferred" in request.prompt
    return answer(documents=["INV-481", "INV-482", "CR-19"], ambiguous=False)
