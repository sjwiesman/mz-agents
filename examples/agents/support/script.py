"""A sorter and a refund agent. The second asks for too much at first, and learns the limit."""

import re

from examples.agents.provider import tried
from mz_workflows.agents import Reply, Request
from mz_workflows.agents.testing import answer, call


def reply(request: Request) -> Reply:
    if request.agent == "sorter":
        return answer(kind="refund" if "refund" in request.prompt else "other")
    past = tried(request)
    if not past:
        found = re.search(r"(\d+) cents", request.prompt)
        assert found
        return call("refund_card", cents=int(found[1]))
    tool, _, ok, content = past[-1]
    if ok:
        return answer(settled_by="card" if tool == "refund_card" else "credit")
    if found := re.search(r"was for (\d+) cents", content):
        return call(tool, cents=int(found[1]))
    if "closed" in content:
        return call("give_credit", cents=past[-1][1]["cents"])
    return Reply(stopped="refused", detail="nothing left to try")
