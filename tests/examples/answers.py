"""Synthetic model answers. The real workers execute the tools, timers and actions."""

import json

from mz_workflows.agents import Call, Final, Reply, Request


def finish(**output):
    return Reply(answer=Final(output=output))


async def pickup(req: Request):
    if "library" in req.prompt:
        return finish(pickup={"entrance": "library", "local_time": "17:15"})
    assert "gym" in req.prompt
    return finish(pickup={"entrance": "gym", "local_time": "17:00"})


async def bookshop(req: Request):
    notes = json.loads(req.prompt)
    assert set(notes) == {"preference", "condition"}
    return finish(matches="map intact" in notes["condition"], reason=notes["condition"])


async def incidents(req: Request):
    if req.output["title"] == "Symptom":
        if "PDF" in req.prompt:
            return finish(feature="PDF export", failure="stalls at 99%")
        return finish(feature="sign in", failure="reset email missing")
    if not req.history:
        return Reply(answer=Call(tool="current_incident", arguments={}))
    assert not req.tools
    status = req.history[0].result
    assert isinstance(status, dict)
    symptom = json.loads(req.prompt)
    assert set(symptom) == {"feature", "failure"}
    impact = status["impact"]
    if symptom["feature"] == "PDF export" and isinstance(impact, str) and "PDF" in impact:
        return finish(incident=status["incident"], reason="PDF exports stall")
    return finish(incident=None, reason="No matching incident")
