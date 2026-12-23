"""A responder that looks for a recent deploy, drains, and pages if it cannot."""

from examples.agents.provider import tried
from mz_workflows.agents import Reply, Request
from mz_workflows.agents.testing import answer, call


def reply(request: Request) -> Reply:
    past = {tool: (ok, content) for tool, _, ok, content in tried(request)}
    if "latest_deploy" not in past:
        return call("latest_deploy")
    deploy = past["latest_deploy"][1]
    recent = isinstance(deploy, dict) and deploy["minutes_ago"] < 60
    cause = f"deploy of {deploy['version']}" if recent else "hardware"
    if "drain_host" not in past:
        return call("drain_host")
    drained = past["drain_host"][0]
    if not drained and "page_someone" not in past:
        return call("page_someone", summary=f"Cannot drain. Likely cause: {cause}")
    return answer(cause=cause, drained=drained)
