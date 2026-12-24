"""One sensible way through trip T1. The script tests the plumbing. It cannot read another note."""

from examples.agents.provider import tried
from mz_workflows.agents import Reply, Request
from mz_workflows.agents.testing import answer, call, calls

WORKS = {
    "Ana": ["F1", "F2"],
    "Rui": ["F1"],
    "Ben": ["F3"],
    "Tia": ["F3"],
    "Lou": ["F1", "F2", "F3"],
    "Max": ["F1", "F2", "F3", "F4"],
}


def reply(request: Request) -> Reply:
    past = tried(request)
    asked = [content for tool, _, _, content in past if tool == "ask_traveller"]
    if not asked:
        return calls(
            ("ask_traveller", {"name": "Ben", "question": "Can you make a flight on Friday after work?"}),
            ("ask_traveller", {"name": "Lou", "question": "When do you have to be at the church?"}),
        )
    if waiting := [name for name, content in zip(("Ben", "Lou"), asked, strict=True) if "answer" not in content]:
        return answer(waiting_for=waiting, compromises=[])
    if not any(tool == "propose_plan" for tool, *_ in past):
        listed = [flight for flight in ("F1", "F2", "F3", "F4") if f'"id": "{flight}"' in request.prompt]
        usable = [flight for flight in listed if f"seats/T1/{flight} is" not in request.prompt]
        return call("propose_plan", verdicts=[verdict(name, listed, usable) for name in WORKS])
    return answer(waiting_for=[], compromises=["Lou has a long journey."])


def verdict(name: str, listed: list[str], usable: list[str]) -> dict:
    works = [flight for flight in WORKS[name] if flight in usable]
    ruled_out = {flight: "It is sold out or does not suit the note." for flight in listed if flight not in works}
    together = ["Ben"] if name == "Tia" else []
    return {"name": name, "needs": "", "ruled_out": ruled_out, "works": works, "unsure": {}, "same_flight_as": together}
