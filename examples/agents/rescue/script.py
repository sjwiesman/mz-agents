"""One script for three agents. The request says which of them is asking."""

from examples.agents.provider import tried
from mz_workflows.agents import Reply, Request
from mz_workflows.agents.testing import answer, call


def reply(request: Request) -> Reply:
    past = tried(request)
    match request.agent:
        case "tracer":
            if not past:
                return call("latest_scan")
            note = past[0][3]
            return answer(parcel="lost" if note is None or "cannot find" in note else "moving")
        case "replacer":
            if past and past[-1][2]:
                return answer(warehouse=past[-1][1]["warehouse"])
            warehouses = request.prompt.partition("Warehouses: ")[2].split(", ")
            if len(past) == len(warehouses):
                return answer(warehouse=None)
            return call("hold_unit", warehouse=warehouses[len(past)])
        case _:
            return lead(past)


def lead(past) -> Reply:
    found = {tool: content for tool, _, _, content in past}
    if "trace_parcel" not in found:
        return call("trace_parcel")
    outcome = "on its way"
    if found["trace_parcel"]["parcel"] == "lost":
        if "find_replacement" not in found:
            return call("find_replacement")
        if found["find_replacement"]["warehouse"] is None:
            return answer(outcome="needs a person")
        outcome = "replacement held"
    return answer(outcome=outcome) if "tell_customer" in found else call("tell_customer", topic=outcome)
