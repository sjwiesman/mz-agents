"""A dispatcher that tries docks and then carriers in the order given. It overdoes it if the notes say so."""

import re

from examples.agents.provider import tried
from mz_workflows.agents import Reply, Request
from mz_workflows.agents.testing import answer, call

# The scripted model recognizes the warning in the tool result.
UNKNOWN = "Nobody knows yet whether this happened."


def reply(request: Request) -> Reply:
    found = re.match(r"Docks: (.*?)\. Carriers: (.*?)\. Notes: (.*)", request.prompt)
    assert found
    docks, carriers = (part.split(", ") for part in found.groups()[:2])
    most = 2 if "two trucks" in found[3] else 1
    past = tried(request)
    held = next((args["dock"] for tool, args, ok, _ in past if tool == "hold_dock" and ok), None)
    offers = [(args["carrier"], ok, str(result)) for tool, args, ok, result in past if tool == "book_carrier"]
    booked = [carrier for carrier, ok, _ in offers if ok]
    unknown = next((carrier for carrier, ok, result in offers if not ok and result.startswith(UNKNOWN)), None)
    asked = [value for _, args, _, _ in past for value in args.values()]
    if not held and (left := [dock for dock in docks if dock not in asked]):
        return call("hold_dock", dock=left[0])
    if (
        held
        and not unknown
        and len(booked) < most
        and (left := [carrier for carrier in carriers if carrier not in asked])
    ):
        return call("book_carrier", dock=held, carrier=left[0])
    return answer(dock=held, carrier=booked[0] if booked else None, unknown=unknown)
