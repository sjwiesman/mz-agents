"""Name the defect, then route it once there is signed evidence."""

from examples.agents.provider import tried
from mz_workflows.agents import Reply, Request
from mz_workflows.agents.testing import answer, call


def reply(request: Request) -> Reply:
    if request.agent == "intake":
        if "liner" in request.prompt:
            return answer(component="liner", symptom="peeling")
        return answer(component="ink", symptom="rubs off")
    if not request.history:
        return call("lab_evidence")
    [(_, _, _, findings)] = tried(request)
    if findings is not None:
        return answer(team="supplier_quality", rationale="Defect confirmed on incoming stock")
    return answer(team="inspection", rationale="No signed findings")
