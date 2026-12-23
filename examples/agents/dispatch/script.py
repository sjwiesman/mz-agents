"""A dispatcher that tries docks and then carriers in the order given."""

import re

from examples.agents.provider import tried
from mz_workflows.agents import Reply, Request
from mz_workflows.agents.testing import answer, call


def reply(request: Request) -> Reply:
    found = re.match(r"Docks: (.*?)\. Carriers: (.*?)\.", request.prompt)
    assert found
    docks, carriers = (part.split(", ") for part in found.groups())
    past = tried(request)
    held = next((args["dock"] for tool, args, ok, _ in past if tool == "hold_dock" and ok), None)
    booked = next((args["carrier"] for tool, args, ok, _ in past if tool == "book_carrier" and ok), None)
    asked = [value for _, args, _, _ in past for value in args.values()]
    if not held and (left := [dock for dock in docks if dock not in asked]):
        return call("hold_dock", dock=left[0])
    if held and not booked and (left := [carrier for carrier in carriers if carrier not in asked]):
        return call("book_carrier", carrier=left[0])
    return answer(dock=held, carrier=booked)
