"""A buyer that takes the substitute and the price from the bulletin."""

import re

from mz_workflows.agents import Reply, Request
from mz_workflows.agents.testing import answer, call


def reply(request: Request) -> Reply:
    found = re.search(r"use (\S+), about (\d+) cents", request.prompt)
    if found and not request.history:
        return call("buy", part=found[1], at_most=int(found[2]) + 20)
    return answer(reason="Named in the bulletin" if found else "No substitute named")
